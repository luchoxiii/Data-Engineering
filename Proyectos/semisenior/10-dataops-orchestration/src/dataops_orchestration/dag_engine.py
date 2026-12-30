"""Motor local de ejecución de DAGs con orden topológico, detección de ciclos, retries, timeouts y SLA.

Semántica de timeouts y cancelación:
- Modo por defecto (`TaskNode.isolate_process=False`): ejecuta tareas in-process en hilos
  (rápido y sin overhead de serialización). Al agotarse `timeout_seconds`, activa el evento
  cooperativo `context["_task_cancel_event"]` (`threading.Event`). Si una tarea ignora la
  cancelación cooperativa, Python no puede interrumpir un hilo arbitrariamente, por lo que el
  motor marca `TaskTimeoutError.still_running=True` y aborta reintentos para impedir solapamiento.
- Modo aislado (`TaskNode.isolate_process=True`): ejecuta la tarea en un subproceso dedicado
  creado con `multiprocessing.get_context("spawn")`. Al vencer `timeout_seconds`, el subproceso
  se termina forzosamente (`Process.terminate()` seguido de `Process.kill()` si no responde),
  garantizando que tareas no cooperativas no sigan ejecutándose en segundo plano.
"""

from __future__ import annotations

import concurrent.futures
import multiprocessing
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from .logger import get_logger

logger = get_logger(__name__)


class CycleDetectedError(ValueError):
    """Se dispara cuando el grafo de dependencias del DAG contiene un ciclo."""


class TaskTimeoutError(TimeoutError):
    """Se dispara cuando una tarea excede su execution_timeout configurado."""

    def __init__(self, message: str, *, still_running: bool = False) -> None:
        super().__init__(message)
        self.still_running = still_running


@dataclass(frozen=True)
class TaskNode:
    """Definición de una tarea en el DAG.

    Attributes:
        task_id: Identificador único de la tarea dentro del DAG.
        callable_fn: Función ejecutable que recibe el diccionario `context`.
        upstream_ids: Dependencias upstream que deben finalizar en SUCCESS.
        retries: Número máximo de reintentos tras fallo o timeout limpio.
        retry_backoff_ms: Backoff base en milisegundos entre reintentos.
        timeout_seconds: Tiempo máximo permitido por intento.
        isolate_process: Si es `False` (por defecto), ejecuta in-process en un hilo con
            cancelación cooperativa mediante `context["_task_cancel_event"]`. Si es `True`,
            ejecuta en un subproceso aislado (`spawn`) que es terminado forzosamente
            (`terminate()` + `kill()`) al exceder `timeout_seconds`.
    """

    task_id: str
    callable_fn: Callable[[dict[str, Any]], Any]
    upstream_ids: tuple[str, ...] = ()
    retries: int = 2
    retry_backoff_ms: int = 50
    timeout_seconds: float = 30.0
    isolate_process: bool = False


@dataclass(frozen=True)
class TaskExecutionResult:
    task_id: str
    status: str  # SUCCESS | FAILED | UPSTREAM_FAILED
    attempts: int
    duration_ms: float
    error_message: str = ""
    output: Any = None


@dataclass(frozen=True)
class DagExecutionResult:
    run_id: str
    dag_id: str
    logical_date: str
    status: str  # SUCCESS | FAILED
    started_utc: str
    finished_utc: str
    duration_ms: float
    sla_breached: bool
    task_results: list[TaskExecutionResult] = field(default_factory=list)


def topological_sort_tasks(tasks: list[TaskNode]) -> list[TaskNode]:
    """Valida dependencias existentes y ordena tareas topológicamente (algoritmo de Kahn)."""
    by_id: dict[str, TaskNode] = {}
    for task in tasks:
        if task.task_id in by_id:
            raise ValueError(f"task_id duplicado en DAG: '{task.task_id}'")
        by_id[task.task_id] = task

    in_degree: dict[str, int] = {t.task_id: 0 for t in tasks}
    dependents: dict[str, list[str]] = {t.task_id: [] for t in tasks}

    for task in tasks:
        for up in task.upstream_ids:
            if up not in by_id:
                raise ValueError(f"Tarea '{task.task_id}' depende de tarea inexistente '{up}'.")
            in_degree[task.task_id] += 1
            dependents[up].append(task.task_id)

    queue: deque[str] = deque(t.task_id for t in tasks if in_degree[t.task_id] == 0)
    ordered: list[TaskNode] = []
    while queue:
        tid = queue.popleft()
        ordered.append(by_id[tid])
        for dep in dependents[tid]:
            in_degree[dep] -= 1
            if in_degree[dep] == 0:
                queue.append(dep)

    if len(ordered) != len(tasks):
        remaining = sorted(tid for tid, deg in in_degree.items() if deg > 0)
        raise CycleDetectedError(f"Ciclo detectado en el DAG entre las tareas: {remaining}")
    return ordered


def _isolated_process_worker(
    fn: Callable[[dict[str, Any]], Any],
    context: dict[str, Any],
    result_conn: Any,
) -> None:
    """Entrypoint top-level (picklable bajo `spawn`) que ejecuta una tarea en subproceso aislado."""
    try:
        result_conn.send(("started", None, None))
        output = fn(context)
        result_conn.send(("ok", output, context))
    except BaseException as exc:  # noqa: BLE001 - propagar fallos controlados al proceso padre
        try:
            result_conn.send(("err", f"{type(exc).__name__}: {exc}", None))
        except OSError:
            pass
    finally:
        try:
            result_conn.close()
        except OSError:
            pass


def _terminate_process_forcibly(proc: multiprocessing.process.BaseProcess) -> bool:
    """Termina forzosamente un subproceso (`terminate()` + `kill()`) y devuelve si sigue vivo."""
    if proc.is_alive():
        proc.terminate()
        proc.join(timeout=0.5)
    if proc.is_alive():
        proc.kill()
        proc.join(timeout=1.0)
    return proc.is_alive()


def _invoke_in_isolated_process(
    fn: Callable[[dict[str, Any]], Any],
    context: dict[str, Any],
    timeout_seconds: float,
) -> Any:
    """Ejecuta `fn(context)` en un subproceso `spawn` y lo termina forzosamente al vencer el timeout."""
    mp_ctx = multiprocessing.get_context("spawn")
    parent_conn, child_conn = mp_ctx.Pipe(duplex=False)
    proc_context = {k: v for k, v in context.items() if k != "_task_cancel_event"}
    proc = mp_ctx.Process(
        target=_isolated_process_worker,
        args=(fn, proc_context, child_conn),
        daemon=True,
    )
    proc.start()
    child_conn.close()

    try:
        # Espera acotada a que el subproceso `spawn` inicialice Python y señalice el inicio real de `fn`
        startup_timeout = max(timeout_seconds, 10.0)
        if not parent_conn.poll(startup_timeout):
            still_alive = _terminate_process_forcibly(proc)
            raise TaskTimeoutError(
                f"El subproceso aislado excedió el tiempo de arranque ({startup_timeout:.2f}s) "
                "y fue terminado forzosamente.",
                still_running=still_alive,
            )
        try:
            first_status, first_payload, first_ctx = parent_conn.recv()
        except EOFError as exc:
            proc.join(timeout=1.0)
            raise RuntimeError(
                f"El subproceso aislado terminó inesperadamente durante el arranque (exitcode={proc.exitcode})."
            ) from exc

        if first_status == "started":
            if parent_conn.poll(timeout_seconds):
                try:
                    status, payload, updated_ctx = parent_conn.recv()
                except EOFError as exc:
                    proc.join(timeout=1.0)
                    raise RuntimeError(
                        f"El subproceso aislado terminó inesperadamente (exitcode={proc.exitcode})."
                    ) from exc
            else:
                still_alive = _terminate_process_forcibly(proc)
                raise TaskTimeoutError(
                    f"La tarea aislada en subproceso excedió el timeout configurado ({timeout_seconds:.2f}s) "
                    "y fue terminada forzosamente.",
                    still_running=still_alive,
                )
        else:
            status, payload, updated_ctx = first_status, first_payload, first_ctx

        proc.join(timeout=1.0)
        if status == "ok":
            if isinstance(updated_ctx, dict):
                context.update(updated_ctx)
            return payload
        raise RuntimeError(str(payload))
    finally:
        try:
            parent_conn.close()
        except OSError:
            pass
        if not proc.is_alive():
            try:
                proc.close()
            except ValueError:
                pass


def _invoke_with_timeout(
    fn: Callable[[dict[str, Any]], Any],
    context: dict[str, Any],
    timeout_seconds: float,
) -> Any:
    """Ejecuta `fn(context)` en hilo in-process con cancelación cooperativa vía `context['_task_cancel_event']`.

    Las tareas ejecutadas en este modo deben consultar `context['_task_cancel_event']` periódicamente
    para abortar limpiamente al vencer `timeout_seconds`. Para forzar la terminación de tareas no
    cooperativas o bloqueantes, configurar `TaskNode(..., isolate_process=True)`.
    """
    cancel_event = threading.Event()
    prev_cancel = context.get("_task_cancel_event")
    context["_task_cancel_event"] = cancel_event
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(fn, context)
    try:
        return future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError as exc:
        cancel_event.set()
        future.cancel()
        # Breve ventana de cortesía para tareas cooperativas que respetan _task_cancel_event
        grace = min(0.05, max(0.01, timeout_seconds * 0.25))
        concurrent.futures.wait([future], timeout=grace)
        still_running = not future.done()
        suffix = (
            " La ejecución previa sigue activa; se abortan reintentos para evitar solapamiento."
            if still_running
            else ""
        )
        raise TaskTimeoutError(
            f"La tarea excedió el timeout configurado ({timeout_seconds:.2f}s).{suffix}",
            still_running=still_running,
        ) from exc
    finally:
        if prev_cancel is None:
            context.pop("_task_cancel_event", None)
        else:
            context["_task_cancel_event"] = prev_cancel
        executor.shutdown(wait=False, cancel_futures=True)


def _run_single_task(
    dag_id: str,
    task: TaskNode,
    context: dict[str, Any],
) -> TaskExecutionResult:
    task_t0 = time.perf_counter()
    attempts = 0
    last_error = ""
    output: Any = None
    succeeded = False

    for attempt in range(task.retries + 1):
        attempts = attempt + 1
        try:
            if task.isolate_process:
                output = _invoke_in_isolated_process(task.callable_fn, context, task.timeout_seconds)
            else:
                output = _invoke_with_timeout(task.callable_fn, context, task.timeout_seconds)
            succeeded = True
            break
        except TaskTimeoutError as exc:
            last_error = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "DAG=%s | task=%s | intento=%d/%d agotó timeout (still_running=%s): %s",
                dag_id,
                task.task_id,
                attempts,
                task.retries + 1,
                exc.still_running,
                last_error,
            )
            # Nunca lanzar un reintento solapado mientras el intento anterior sigue ejecutándose
            if exc.still_running:
                break
            if attempt < task.retries and task.retry_backoff_ms > 0:
                time.sleep((task.retry_backoff_ms / 1000.0) * (2**attempt))
        except Exception as exc:  # noqa: BLE001 - captura controlada por motor de orquestación
            last_error = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "DAG=%s | task=%s | intento=%d/%d falló: %s",
                dag_id,
                task.task_id,
                attempts,
                task.retries + 1,
                last_error,
            )
            if attempt < task.retries and task.retry_backoff_ms > 0:
                time.sleep((task.retry_backoff_ms / 1000.0) * (2**attempt))

    duration_ms = round((time.perf_counter() - task_t0) * 1000.0, 2)
    if succeeded:
        return TaskExecutionResult(
            task_id=task.task_id,
            status="SUCCESS",
            attempts=attempts,
            duration_ms=duration_ms,
            output=output,
        )
    return TaskExecutionResult(
        task_id=task.task_id,
        status="FAILED",
        attempts=attempts,
        duration_ms=duration_ms,
        error_message=last_error,
    )


def execute_dag(
    dag_id: str,
    run_id: str,
    logical_date: str,
    tasks: list[TaskNode],
    context: dict[str, Any],
    sla_seconds: float = 60.0,
    on_failure_callback: Callable[[TaskExecutionResult], None] | None = None,
    max_parallel_tasks: int = 4,
) -> DagExecutionResult:
    """Ejecuta un DAG completo por oleadas topológicas (soporta paralelismo en ramas independientes, retries, timeouts y SLA)."""
    ordered = topological_sort_tasks(tasks)
    started_utc = datetime.now(timezone.utc).isoformat()
    dag_t0 = time.perf_counter()

    statuses: dict[str, str] = {}
    results_by_id: dict[str, TaskExecutionResult] = {}
    pending: list[TaskNode] = list(ordered)
    dag_failed = False

    while pending:
        ready = [t for t in pending if all(u in statuses for u in t.upstream_ids)]
        pending = [t for t in pending if t not in ready]

        runnable: list[TaskNode] = []
        for task in ready:
            failed_upstreams = [u for u in task.upstream_ids if statuses.get(u) != "SUCCESS"]
            if failed_upstreams:
                res = TaskExecutionResult(
                    task_id=task.task_id,
                    status="UPSTREAM_FAILED",
                    attempts=0,
                    duration_ms=0.0,
                    error_message=f"Bloqueada por fallo upstream: {failed_upstreams}",
                )
                statuses[task.task_id] = "UPSTREAM_FAILED"
                results_by_id[task.task_id] = res
                dag_failed = True
            else:
                runnable.append(task)

        if len(runnable) == 1:
            wave_results = [_run_single_task(dag_id, runnable[0], context)]
        elif len(runnable) > 1:
            workers = max(1, min(max_parallel_tasks, len(runnable)))
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
                futs = [pool.submit(_run_single_task, dag_id, t, context) for t in runnable]
                wave_results = [f.result() for f in futs]
        else:
            wave_results = []

        for res in wave_results:
            statuses[res.task_id] = res.status
            results_by_id[res.task_id] = res
            if res.status != "SUCCESS":
                dag_failed = True
                if on_failure_callback is not None:
                    try:
                        on_failure_callback(res)
                    except Exception as cb_exc:  # noqa: BLE001 - un fallo de alerta nunca debe impedir auditoría
                        logger.warning(
                            "DAG=%s | task=%s | on_failure_callback falló: %s: %s",
                            dag_id,
                            res.task_id,
                            type(cb_exc).__name__,
                            cb_exc,
                        )

    results = [results_by_id[t.task_id] for t in ordered]
    dag_duration_ms = round((time.perf_counter() - dag_t0) * 1000.0, 2)
    sla_breached = dag_duration_ms > (sla_seconds * 1000.0)
    finished_utc = datetime.now(timezone.utc).isoformat()
    return DagExecutionResult(
        run_id=run_id,
        dag_id=dag_id,
        logical_date=logical_date,
        status="FAILED" if dag_failed else "SUCCESS",
        started_utc=started_utc,
        finished_utc=finished_utc,
        duration_ms=dag_duration_ms,
        sla_breached=sla_breached,
        task_results=results,
    )
