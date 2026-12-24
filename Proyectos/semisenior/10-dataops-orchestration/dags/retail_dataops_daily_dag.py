"""DAG modular diario de Apache Airflow (DataOps + dbt + PostgreSQL + Alertas SLA).

Buenas prácticas aplicadas (Airflow 2.10+ / Cloud Composer / AWS MWAA):
- Cero ejecución de consultas DB/API en el nivel superior del archivo (parseo rápido).
- Detección portátil de `DBT_PROJECT_DIR` (Cloud Composer `/home/airflow/gcs/data/dbt`,
  AWS MWAA `/usr/local/airflow/dags/dbt` o local `/opt/airflow/dbt`) con target/log en `/tmp`.
- Idempotencia estricta por `{{ ds }}` (logical_date) compatible con backfills.
- Retries con backoff exponencial, execution_timeout por tarea, `on_failure_callback` y `sla_miss_callback`.
- Secretos y conexiones administrados exclusivamente vía Airflow Connections / Variables / env vars.
"""

from __future__ import annotations

import logging
import os
import shlex
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger("airflow.task.retail_dataops")


def _resolve_dbt_project_dir() -> str:
    """Resuelve la ruta del proyecto dbt sin hardcodear un único runtime cloud/local."""
    explicit = os.environ.get("DBT_PROJECT_DIR", "").strip()
    if explicit:
        return explicit
    for candidate in (
        "/home/airflow/gcs/data/dbt",  # GCP Cloud Composer
        "/usr/local/airflow/dags/dbt",  # AWS MWAA
        "/opt/airflow/dbt",  # Docker / Podman Compose local
    ):
        if os.path.isdir(candidate):
            return candidate
    return "/opt/airflow/dbt"


DBT_PROJECT_DIR = _resolve_dbt_project_dir()
DBT_TARGET = os.environ.get("DBT_TARGET", "dev")
DBT_TARGET_PATH = os.environ.get("DBT_TARGET_PATH", "/tmp/dbt_target")
DBT_LOG_PATH = os.environ.get("DBT_LOG_PATH", "/tmp/dbt_logs")


def _notify_task_failure(context: dict[str, Any]) -> None:
    """Callback estructurado de alerta ante fallos de tarea (sin exponer secretos)."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "retail_dataops_daily"
    task_id = ti.task_id if ti else "unknown"
    logical_date = context.get("ds", "unknown")
    exc = context.get("exception")
    logger.error(
        "DATAOPS_ALERT | severity=CRITICAL | dag=%s | task=%s | ds=%s | error=%s",
        dag_id,
        task_id,
        logical_date,
        type(exc).__name__ if exc else "TaskFailed",
    )


def _notify_sla_miss(
    dag: Any,
    task_list: str,
    blocking_task_list: str,
    slas: Any,
    blocking_tis: Any,
) -> None:
    """Callback estructurado ante incumplimiento de SLA del DAG."""
    logger.warning(
        "DATAOPS_SLA_MISS | severity=CRITICAL | dag=%s | tasks=%s | blocking=%s",
        getattr(dag, "dag_id", "retail_dataops_daily"),
        task_list,
        blocking_task_list,
    )


def _run_python_stage(stage: str, logical_date: str, run_id: str = "") -> dict[str, Any]:
    """Invoca de forma lazy el paquete `dataops_orchestration` dentro de la tarea."""
    from dataops_orchestration.config import load_config
    from dataops_orchestration.pipeline import run_single_stage

    cfg = load_config()
    return run_single_stage(cfg, stage=stage, logical_date=logical_date, run_id=run_id)


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "dataops-platform",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=15),
    "sla": timedelta(minutes=30),
    "on_failure_callback": _notify_task_failure,
}

with DAG(
    dag_id="retail_dataops_daily",
    description="Pipeline DataOps diario: extracción -> calidad/cuarentena -> staging PostgreSQL -> dbt -> SLA.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 3, 1, tzinfo=timezone.utc),
    schedule="0 6 * * *",
    catchup=False,
    max_active_runs=1,
    sla_miss_callback=_notify_sla_miss,
    tags=["dataops", "retail", "dbt", "postgresql", "semi-senior"],
    doc_md=__doc__,
) as dag:
    with TaskGroup(group_id="ingest_and_validate") as ingest_group:
        extract_raw = PythonOperator(
            task_id="extract_orders_batch",
            python_callable=_run_python_stage,
            op_kwargs={"stage": "extract", "logical_date": "{{ ds }}", "run_id": "{{ run_id }}"},
            execution_timeout=timedelta(minutes=5),
        )

        validate_quality = PythonOperator(
            task_id="validate_and_quarantine",
            python_callable=_run_python_stage,
            op_kwargs={"stage": "validate", "logical_date": "{{ ds }}", "run_id": "{{ run_id }}"},
            execution_timeout=timedelta(minutes=10),
        )

        load_staging = PythonOperator(
            task_id="load_staging_postgres",
            python_callable=_run_python_stage,
            op_kwargs={"stage": "load", "logical_date": "{{ ds }}", "run_id": "{{ run_id }}"},
            execution_timeout=timedelta(minutes=10),
        )

        extract_raw >> validate_quality >> load_staging

    with TaskGroup(group_id="dbt_transformations") as dbt_group:
        dbt_dir_q = shlex.quote(DBT_PROJECT_DIR)
        dbt_target_q = shlex.quote(DBT_TARGET)
        dbt_target_path_q = shlex.quote(DBT_TARGET_PATH)
        dbt_log_path_q = shlex.quote(DBT_LOG_PATH)

        dbt_run = BashOperator(
            task_id="dbt_run_models",
            bash_command=(
                f"dbt --log-path {dbt_log_path_q} run "
                f"--project-dir {dbt_dir_q} --profiles-dir {dbt_dir_q} "
                f"--target {dbt_target_q} --target-path {dbt_target_path_q} "
                "--vars '{\"logical_date\": \"{{ ds }}\"}'"
            ),
            execution_timeout=timedelta(minutes=15),
        )

        dbt_test = BashOperator(
            task_id="dbt_test_quality",
            bash_command=(
                f"dbt --log-path {dbt_log_path_q} test "
                f"--project-dir {dbt_dir_q} --profiles-dir {dbt_dir_q} "
                f"--target {dbt_target_q} --target-path {dbt_target_path_q}"
            ),
            execution_timeout=timedelta(minutes=10),
        )

        dbt_run >> dbt_test

    publish_metrics = PythonOperator(
        task_id="publish_ops_metrics_and_alerts",
        python_callable=_run_python_stage,
        op_kwargs={"stage": "metrics", "logical_date": "{{ ds }}", "run_id": "{{ run_id }}"},
        execution_timeout=timedelta(minutes=5),
    )

    ingest_group >> dbt_group >> publish_metrics
