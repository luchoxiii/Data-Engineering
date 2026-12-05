"""Pruebas del validador dbt-bigquery, linaje DAG y optimizaciones SQL."""

from __future__ import annotations

import shutil
from pathlib import Path

from bq_warehouse.dbt_validator import validate_dbt_project

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_dbt_project_passes_all_dag_optimization_and_security_checks() -> None:
    report = validate_dbt_project(PROJECT_ROOT / "dbt", PROJECT_ROOT / "sql")
    assert report.is_valid, f"Errores inesperados: {report.errors}"
    assert set(report.models_found) == {
        "stg_customers",
        "stg_products",
        "stg_orders",
        "int_orders_enriched",
        "dim_customers",
        "dim_products",
        "fct_orders",
        "mart_daily_kpis",
        "mart_customer_ltv",
    }
    assert "raw_retail.raw_orders" in report.sources_found
    assert "custom_schema_macro_present" in report.checks_passed
    assert "staging_nan_inf_and_timestamp_safe" in report.checks_passed
    assert "incremental_partitioned_clustered_fact" in report.checks_passed
    assert "dbt_tests_and_unit_tests_complete" in report.checks_passed
    mermaid = report.to_mermaid()
    assert "flowchart LR" in mermaid
    assert "fct_orders" in mermaid


def test_dbt_validator_detects_missing_schema_macro_and_bad_sql(tmp_path: Path) -> None:
    dbt_copy = tmp_path / "dbt"
    shutil.copytree(PROJECT_ROOT / "dbt", dbt_copy)
    (dbt_copy / "macros" / "generate_schema_name.sql").unlink()

    report = validate_dbt_project(dbt_copy)
    assert not report.is_valid
    assert any("generate_schema_name.sql" in e for e in report.errors)


def test_dbt_validator_detects_select_star_and_leaked_keyfile(tmp_path: Path) -> None:
    dbt_copy = tmp_path / "dbt"
    shutil.copytree(PROJECT_ROOT / "dbt", dbt_copy)

    # Inyectar anti-patrón SELECT * y fuga de clave privada
    bad_model = dbt_copy / "models" / "marts" / "mart_daily_kpis.sql"
    bad_model.write_text("{{ config(materialized='table') }}\nSELECT * FROM {{ ref('fct_orders') }}\n", encoding="utf-8")
    bad_profile = dbt_copy / "profiles.yml"
    bad_profile.write_text(
        bad_profile.read_text(encoding="utf-8") + "\n# -----BEGIN PRIVATE KEY-----\n",
        encoding="utf-8",
    )

    report = validate_dbt_project(dbt_copy)
    assert not report.is_valid
    joined = " | ".join(report.errors)
    assert "SELECT *" in joined
    assert "credencial GCP" in joined
