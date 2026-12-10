"""DAG parametrizado de backfill controlado por rango de fechas (ejecución bajo demanda).

Permite reprocesar particiones históricas de forma idempotente validando estrictamente
los parámetros `start_date` y `end_date` con formato ISO-8601 (`YYYY-MM-DD`).
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import Any

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator

logger = logging.getLogger("airflow.task.retail_dataops_backfill")


def _notify_backfill_failure(context: dict[str, Any]) -> None:
    """Callback estructurado de alerta ante fallos del DAG de backfill."""
    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "retail_dataops_backfill"
    task_id = ti.task_id if ti else "unknown"
    exc = context.get("exception")
    logger.error(
        "DATAOPS_ALERT | severity=CRITICAL | dag=%s | task=%s | error=%s",
        dag_id,
        task_id,
        type(exc).__name__ if exc else "BackfillFailed",
    )


def _execute_backfill(start_date: str, end_date: str) -> dict[str, Any]:
    """Ejecuta backfill idempotente usando el orquestador DataOps con importación lazy."""
    from dataops_orchestration.config import load_config
    from dataops_orchestration.pipeline import run_backfill

    cfg = load_config()
    summary = run_backfill(cfg, start_date=start_date, end_date=end_date)
    return {
        "dates_processed": summary.dates_processed,
        "runs_succeeded": summary.runs_succeeded,
        "runs_failed": summary.runs_failed,
        "total_valid_rows": summary.total_valid_rows,
    }


DEFAULT_ARGS: dict[str, Any] = {
    "owner": "dataops-platform",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _notify_backfill_failure,
}

with DAG(
    dag_id="retail_dataops_backfill",
    description="Backfill controlado e idempotente por rango de fechas (disparo manual).",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 3, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "start_date": Param(
            default="2025-03-01",
            type="string",
            pattern=r"^\d{4}-\d{2}-\d{2}$",
            description="Fecha inicial inclusiva del backfill (YYYY-MM-DD).",
        ),
        "end_date": Param(
            default="2025-03-03",
            type="string",
            pattern=r"^\d{4}-\d{2}-\d{2}$",
            description="Fecha final inclusiva del backfill (YYYY-MM-DD).",
        ),
    },
    tags=["dataops", "backfill", "manual", "semi-senior"],
    doc_md=__doc__,
) as dag:
    run_range_backfill = PythonOperator(
        task_id="execute_idempotent_backfill",
        python_callable=_execute_backfill,
        op_kwargs={
            "start_date": "{{ params.start_date }}",
            "end_date": "{{ params.end_date }}",
        },
        execution_timeout=timedelta(minutes=30),
    )

    run_range_backfill
