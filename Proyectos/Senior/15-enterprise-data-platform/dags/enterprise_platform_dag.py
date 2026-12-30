"""DAG Airflow 2.10+ para orquestación End-to-End de la Plataforma Empresarial (Proyecto 15)."""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.utils.task_group import TaskGroup
except ImportError:  # pragma: no cover - permite parseo AST y pruebas sin Airflow instalado
    DAG = None
    BashOperator = None
    TaskGroup = None

DEFAULT_ARGS = {
    "owner": "luchoxiii",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}

if DAG is not None and BashOperator is not None and TaskGroup is not None:
    with DAG(
        dag_id="enterprise_data_platform_end_to_end",
        description="Ingesta Batch+Streaming, Medallion Parquet, dbt marts, Calidad/RBAC y FinOps/SLO.",
        default_args=DEFAULT_ARGS,
        start_date=datetime(2026, 1, 1),
        schedule="0 * * * *",
        catchup=False,
        max_active_runs=1,
        tags=["senior", "enterprise-platform", "medallion", "finops"],
    ) as dag:
        with TaskGroup(group_id="ingestion_and_medallion") as tg_ingest:
            run_platform = BashOperator(
                task_id="run_batch_and_streaming_lakehouse",
                bash_command="enterprise-platform --batch-rows 200 --stream-events 120 --role engineer --finops-report --json-summary",
            )

        with TaskGroup(group_id="dbt_gold_marts") as tg_dbt:
            dbt_build = BashOperator(
                task_id="dbt_build_marts",
                bash_command="dbt build --project-dir dbt --profiles-dir dbt",
            )

        with TaskGroup(group_id="governance_and_slo") as tg_gov:
            validate_stack = BashOperator(
                task_id="validate_platform_controls",
                bash_command="enterprise-platform --validate-platform --json-summary",
            )

        tg_ingest >> tg_dbt >> tg_gov
