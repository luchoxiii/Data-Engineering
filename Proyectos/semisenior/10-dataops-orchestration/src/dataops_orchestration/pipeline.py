"""Orquestador principal y CLI `dataops-orchestrator` (ejecución diaria, backfill y validación CI/CD)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sqlite3
import sys
import uuid
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable

from .config import DataOpsConfig, load_config
from .dag_engine import DagExecutionResult, TaskExecutionResult, TaskNode, execute_dag
from .dataops_validator import validate_dataops_artifacts
from .logger import get_logger
from .security import normalize_run_id, rust_acceleration_status, validate_iso_date
from .tasks import (
    dispatch_alert_webhook,
    ensure_backend_ready,
    open_postgres_connection,
    open_sqlite_connection,
    task_extract_orders,
    task_load_staging,
    task_publish_metrics_and_alerts,
    task_run_quality_tests,
    task_transform_dbt_marts,
    task_validate_and_quarantine,
)

logger = get_logger(__name__)

DAG_ID = "retail_dataops_daily"


@dataclass(frozen=True)
class DailyRunSummary:
    run_id: str
    dag_id: str
    logical_date: str
    trigger_type: str
    status: str
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duplicates_removed: int
    mart_rows: int
    error_rate_pct: float
    duration_ms: float
    sla_breached: bool
    alerts_emitted: list[str] = field(default_factory=list)
    task_statuses: dict[str, str] = field(default_factory=dict)
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


@dataclass(frozen=True)
class BackfillSummary:
    start_date: str
    end_date: str
    dates_processed: list[str]
    runs_succeeded: int
    runs_failed: int
    total_rows_read: int
    total_valid_rows: int
    total_quarantined_rows: int
    daily_runs: list[DailyRunSummary] = field(default_factory=list)


def _persist_audit(
    config: DataOpsConfig,
    dag_result: DagExecutionResult,
    trigger_type: str,
    ctx: dict[str, Any],
) -> None:
    now_utc = datetime.now(timezone.utc).isoformat()
    dag_row = (
        dag_result.run_id,
        dag_result.dag_id,
        dag_result.logical_date,
        trigger_type,
        dag_result.status,
        int(ctx.get("rows_read", 0)),
        int(ctx.get("rows_valid", 0)),
        int(ctx.get("rows_quarantined", 0)),
        int(ctx.get("duplicates_removed", 0)),
        float(ctx.get("error_rate_pct", 0.0)),
        dag_result.duration_ms,
        dag_result.started_utc,
        dag_result.finished_utc,
    )
    task_rows = [
        (
            dag_result.run_id,
            tr.task_id,
            tr.status,
            tr.attempts,
            tr.duration_ms,
            tr.error_message,
            now_utc,
        )
        for tr in dag_result.task_results
    ]

    if config.db_backend == "postgres":
        with closing(open_postgres_connection(config.postgres)) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ops.dag_run_audit (
                        run_id, dag_id, logical_date, trigger_type, status,
                        rows_read, rows_valid, rows_quarantined, duplicates_removed,
                        error_rate_pct, duration_ms, started_utc, finished_utc
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id) DO UPDATE SET
                        trigger_type = EXCLUDED.trigger_type,
                        status = EXCLUDED.status,
                        rows_read = EXCLUDED.rows_read,
                        rows_valid = EXCLUDED.rows_valid,
                        rows_quarantined = EXCLUDED.rows_quarantined,
                        duplicates_removed = EXCLUDED.duplicates_removed,
                        error_rate_pct = EXCLUDED.error_rate_pct,
                        duration_ms = EXCLUDED.duration_ms,
                        finished_utc = EXCLUDED.finished_utc
                    """,
                    dag_row,
                )
                cur.executemany(
                    """
                    INSERT INTO ops.task_run_audit (
                        run_id, task_id, status, attempts, duration_ms, error_message, executed_utc
                    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run_id, task_id) DO UPDATE SET
                        status = EXCLUDED.status,
                        attempts = EXCLUDED.attempts,
                        duration_ms = EXCLUDED.duration_ms,
                        error_message = EXCLUDED.error_message,
                        executed_utc = EXCLUDED.executed_utc
                    """,
                    task_rows,
                )
                if dag_result.sla_breached:
                    sla_msg = f"SLA excedido: {dag_result.duration_ms:.1f}ms > {config.sla_seconds * 1000:.1f}ms"
                    cur.execute(
                        """
                        INSERT INTO ops.sla_alerts (run_id, logical_date, severity, alert_code, message, created_utc)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (run_id, alert_code) DO UPDATE SET
                            logical_date = EXCLUDED.logical_date,
                            severity = EXCLUDED.severity,
                            message = EXCLUDED.message,
                            created_utc = EXCLUDED.created_utc
                        """,
                        (dag_result.run_id, dag_result.logical_date, "CRITICAL", "SLA_BREACH", sla_msg, now_utc),
                    )
                    ctx.setdefault("alerts_emitted", []).append(f"SLA_BREACH: {sla_msg}")
            conn.commit()
        return

    with closing(open_sqlite_connection(config.local_db_path)) as conn:
        conn.execute(
            """
            INSERT INTO dag_run_audit (
                run_id, dag_id, logical_date, trigger_type, status,
                rows_read, rows_valid, rows_quarantined, duplicates_removed,
                error_rate_pct, duration_ms, started_utc, finished_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id) DO UPDATE SET
                trigger_type = excluded.trigger_type,
                status = excluded.status,
                rows_read = excluded.rows_read,
                rows_valid = excluded.rows_valid,
                rows_quarantined = excluded.rows_quarantined,
                duplicates_removed = excluded.duplicates_removed,
                error_rate_pct = excluded.error_rate_pct,
                duration_ms = excluded.duration_ms,
                finished_utc = excluded.finished_utc
            """,
            dag_row,
        )
        conn.executemany(
            """
            INSERT INTO task_run_audit (
                run_id, task_id, status, attempts, duration_ms, error_message, executed_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(run_id, task_id) DO UPDATE SET
                status = excluded.status,
                attempts = excluded.attempts,
                duration_ms = excluded.duration_ms,
                error_message = excluded.error_message,
                executed_utc = excluded.executed_utc
            """,
            task_rows,
        )
        if dag_result.sla_breached:
            sla_msg = f"SLA excedido: {dag_result.duration_ms:.1f}ms > {config.sla_seconds * 1000:.1f}ms"
            conn.execute(
                """
                INSERT INTO sla_alerts (run_id, logical_date, severity, alert_code, message, created_utc)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id, alert_code) DO UPDATE SET
                    logical_date = excluded.logical_date,
                    severity = excluded.severity,
                    message = excluded.message,
                    created_utc = excluded.created_utc
                """,
                (dag_result.run_id, dag_result.logical_date, "CRITICAL", "SLA_BREACH", sla_msg, now_utc),
            )
            ctx.setdefault("alerts_emitted", []).append(f"SLA_BREACH: {sla_msg}")
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")


def build_daily_tasks(
    config: DataOpsConfig,
    task_overrides: dict[str, Callable[[dict[str, Any]], Any]] | None = None,
) -> list[TaskNode]:
    """Construye el grafo de 6 tareas con dependencias explícitas, retries y timeouts."""
    ov = task_overrides or {}
    return [
        TaskNode(
            task_id="extract_orders_batch",
            callable_fn=ov.get("extract_orders_batch", task_extract_orders),
            upstream_ids=(),
            retries=config.max_retries,
            retry_backoff_ms=config.retry_backoff_ms,
            timeout_seconds=config.task_timeout_seconds,
        ),
        TaskNode(
            task_id="validate_and_quarantine",
            callable_fn=ov.get("validate_and_quarantine", task_validate_and_quarantine),
            upstream_ids=("extract_orders_batch",),
            retries=config.max_retries,
            retry_backoff_ms=config.retry_backoff_ms,
            timeout_seconds=config.task_timeout_seconds,
        ),
        TaskNode(
            task_id="load_staging_postgres",
            callable_fn=ov.get("load_staging_postgres", task_load_staging),
            upstream_ids=("validate_and_quarantine",),
            retries=config.max_retries,
            retry_backoff_ms=config.retry_backoff_ms,
            timeout_seconds=config.task_timeout_seconds,
        ),
        TaskNode(
            task_id="dbt_run_models",
            callable_fn=ov.get("dbt_run_models", task_transform_dbt_marts),
            upstream_ids=("load_staging_postgres",),
            retries=config.max_retries,
            retry_backoff_ms=config.retry_backoff_ms,
            timeout_seconds=config.task_timeout_seconds,
        ),
        TaskNode(
            task_id="dbt_test_quality",
            callable_fn=ov.get("dbt_test_quality", task_run_quality_tests),
            upstream_ids=("dbt_run_models",),
            retries=0,  # Un test de calidad fallido no debe enmascararse con reintentos
            retry_backoff_ms=0,
            timeout_seconds=config.task_timeout_seconds,
        ),
        TaskNode(
            task_id="publish_ops_metrics_and_alerts",
            callable_fn=ov.get("publish_ops_metrics_and_alerts", task_publish_metrics_and_alerts),
            upstream_ids=("dbt_test_quality",),
            retries=config.max_retries,
            retry_backoff_ms=config.retry_backoff_ms,
            timeout_seconds=config.task_timeout_seconds,
        ),
    ]


def run_daily_dag(
    config: DataOpsConfig,
    logical_date: str,
    trigger_type: str = "manual",
    task_overrides: dict[str, Callable[[dict[str, Any]], Any]] | None = None,
) -> DailyRunSummary:
    """Ejecuta el DAG completo para una fecha lógica `YYYY-MM-DD` registrando auditoría y SLA."""
    validate_iso_date(logical_date)
    ensure_backend_ready(config)

    run_id = str(uuid.uuid4())
    ctx: dict[str, Any] = {
        "config": config,
        "run_id": run_id,
        "logical_date": logical_date,
        "alerts_emitted": [],
    }
    failure_alerts: list[str] = []

    def _on_fail(tr: TaskExecutionResult) -> None:
        msg = f"TASK_FAILED: {tr.task_id} ({tr.error_message})"
        failure_alerts.append(msg)
        logger.error("DATAOPS_ALERT | severity=CRITICAL | ds=%s | %s", logical_date, msg)
        if config.alert_webhook_url:
            dispatch_alert_webhook(
                config.alert_webhook_url,
                {
                    "run_id": run_id,
                    "dag_id": DAG_ID,
                    "logical_date": logical_date,
                    "severity": "CRITICAL",
                    "alert_code": "TASK_FAILED",
                    "task_id": tr.task_id,
                    "message": msg,
                },
            )

    tasks = build_daily_tasks(config, task_overrides=task_overrides)
    dag_res = execute_dag(
        dag_id=DAG_ID,
        run_id=run_id,
        logical_date=logical_date,
        tasks=tasks,
        context=ctx,
        sla_seconds=config.sla_seconds,
        on_failure_callback=_on_fail,
    )
    ctx.setdefault("alerts_emitted", []).extend(failure_alerts)
    _persist_audit(config, dag_res, trigger_type=trigger_type, ctx=ctx)
    if dag_res.sla_breached and config.alert_webhook_url:
        sla_msg = f"SLA excedido: {dag_res.duration_ms:.1f}ms > {config.sla_seconds * 1000:.1f}ms"
        dispatch_alert_webhook(
            config.alert_webhook_url,
            {
                "run_id": run_id,
                "dag_id": DAG_ID,
                "logical_date": logical_date,
                "severity": "CRITICAL",
                "alert_code": "SLA_BREACH",
                "message": sla_msg,
            },
        )

    summary = DailyRunSummary(
        run_id=run_id,
        dag_id=DAG_ID,
        logical_date=logical_date,
        trigger_type=trigger_type,
        status=dag_res.status,
        rows_read=int(ctx.get("rows_read", 0)),
        rows_valid=int(ctx.get("rows_valid", 0)),
        rows_quarantined=int(ctx.get("rows_quarantined", 0)),
        duplicates_removed=int(ctx.get("duplicates_removed", 0)),
        mart_rows=int(ctx.get("mart_rows", 0)),
        error_rate_pct=float(ctx.get("error_rate_pct", 0.0)),
        duration_ms=dag_res.duration_ms,
        sla_breached=dag_res.sla_breached,
        alerts_emitted=list(ctx.get("alerts_emitted", [])),
        task_statuses={t.task_id: t.status for t in dag_res.task_results},
    )
    logger.info(
        "DAG %s [%s] | status=%s | read=%d | valid=%d | quarantine=%d | marts=%d | duration=%.1fms",
        DAG_ID,
        logical_date,
        summary.status,
        summary.rows_read,
        summary.rows_valid,
        summary.rows_quarantined,
        summary.mart_rows,
        summary.duration_ms,
    )
    return summary


def run_backfill(
    config: DataOpsConfig,
    start_date: str,
    end_date: str,
) -> BackfillSummary:
    """Ejecuta un backfill idempotente día por día entre `start_date` y `end_date` inclusive."""
    d_start = validate_iso_date(start_date)
    d_end = validate_iso_date(end_date)
    if d_end < d_start:
        raise ValueError(f"end_date ({end_date}) no puede ser anterior a start_date ({start_date}).")
    if (d_end - d_start).days > 366:
        raise ValueError("Rango máximo de backfill por ejecución acotado a 366 días (anti-DoS).")

    runs: list[DailyRunSummary] = []
    dates: list[str] = []
    cur = d_start
    while cur <= d_end:
        ds = cur.isoformat()
        dates.append(ds)
        runs.append(run_daily_dag(config, logical_date=ds, trigger_type="backfill"))
        cur += timedelta(days=1)

    return BackfillSummary(
        start_date=start_date,
        end_date=end_date,
        dates_processed=dates,
        runs_succeeded=sum(1 for r in runs if r.status == "SUCCESS"),
        runs_failed=sum(1 for r in runs if r.status != "SUCCESS"),
        total_rows_read=sum(r.rows_read for r in runs),
        total_valid_rows=sum(r.rows_valid for r in runs),
        total_quarantined_rows=sum(r.rows_quarantined for r in runs),
        daily_runs=runs,
    )


def run_single_stage(
    config: DataOpsConfig,
    stage: str,
    logical_date: str,
    run_id: str = "",
) -> dict[str, Any]:
    """Punto de entrada idempotente invocado por PythonOperator desde `dags/retail_dataops_daily_dag.py`."""
    validate_iso_date(logical_date)
    ensure_backend_ready(config)
    safe_run_id = normalize_run_id(run_id, fallback=f"stage-{logical_date}")
    ctx: dict[str, Any] = {
        "config": config,
        "run_id": safe_run_id,
        "logical_date": logical_date,
    }
    if stage == "extract":
        return task_extract_orders(ctx)
    if stage == "validate":
        task_extract_orders(ctx)
        return task_validate_and_quarantine(ctx)
    if stage == "load":
        ctx["export_quarantine"] = False
        task_extract_orders(ctx)
        task_validate_and_quarantine(ctx)
        return task_load_staging(ctx)
    if stage == "metrics":
        ctx["export_quarantine"] = False
        started_utc = datetime.now(timezone.utc).isoformat()
        task_extract_orders(ctx)
        task_validate_and_quarantine(ctx)
        metrics_res = task_publish_metrics_and_alerts(ctx)
        finished_utc = datetime.now(timezone.utc).isoformat()
        airflow_dag_res = DagExecutionResult(
            run_id=safe_run_id,
            dag_id=DAG_ID,
            logical_date=logical_date,
            status="SUCCESS",
            started_utc=started_utc,
            finished_utc=finished_utc,
            duration_ms=0.0,
            sla_breached=False,
            task_results=[
                TaskExecutionResult(
                    task_id="publish_ops_metrics_and_alerts",
                    status="SUCCESS",
                    attempts=1,
                    duration_ms=0.0,
                )
            ],
        )
        _persist_audit(config, airflow_dag_res, trigger_type="airflow", ctx=ctx)
        return {**metrics_res, "run_id": safe_run_id, "audit_persisted": True}
    raise ValueError(f"Etapa desconocida: '{stage}'")


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="dataops-orchestrator",
        description="Orquestador DataOps: DAGs Airflow, dbt, CI/CD, retries, timeouts, backfills y alertas.",
    )
    parser.add_argument(
        "--validate-dataops",
        action="store_true",
        help="Audita DAGs Airflow, dbt, compose.yaml, GitHub Actions CI, SQL y controles OWASP.",
    )
    parser.add_argument("--date", default="", help="Fecha lógica única a ejecutar (YYYY-MM-DD).")
    parser.add_argument("--start-date", default="", help="Fecha inicial de backfill (YYYY-MM-DD).")
    parser.add_argument("--end-date", default="", help="Fecha final de backfill (YYYY-MM-DD).")
    parser.add_argument("--db-backend", choices=("sqlite", "postgres"), default=None)
    parser.add_argument("--json-summary", action="store_true", help="Imprime el resumen en formato JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.db_backend:
            config = dataclasses.replace(config, db_backend=args.db_backend)

        if args.validate_dataops:
            report = validate_dataops_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos DataOps validados (%d controles) | dags=%d | dbt_models=%d: %s",
                    len(report.checks_passed),
                    report.dags_checked,
                    report.dbt_models_checked,
                    ", ".join(report.checks_passed),
                )
            if not report.passed:
                for err in report.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        if args.start_date or args.end_date:
            if not (args.start_date and args.end_date):
                raise ValueError("Para backfill debés especificar ambos parámetros: --start-date y --end-date.")
            summary = run_backfill(config, start_date=args.start_date, end_date=args.end_date)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(summary), indent=2, ensure_ascii=False))
            return 0 if summary.runs_failed == 0 else 1

        target_date = args.date or "2025-03-01"
        daily = run_daily_dag(config, logical_date=target_date, trigger_type="manual")
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(daily), indent=2, ensure_ascii=False))
        return 0 if daily.status == "SUCCESS" else 1
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI dataops-orchestrator: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
