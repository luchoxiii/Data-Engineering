"""Pruebas de gobernanza para Unity Catalog SQL y Databricks Asset Bundle (DAB)."""

from __future__ import annotations

from pathlib import Path

from lakehouse.security import validate_governance_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_project_governance_artifacts_pass_all_checks() -> None:
    report = validate_governance_artifacts(PROJECT_ROOT)
    assert report.is_valid, f"Errores de gobernanza: {report.errors}"
    assert "unity_catalog_hierarchy" in report.checks_passed
    assert "rbac_least_privilege" in report.checks_passed
    assert "pii_dynamic_masking" in report.checks_passed
    assert "unity_catalog_idempotent_ddl_and_volumes" in report.checks_passed
    assert "unity_catalog_tagging_and_cdf" in report.checks_passed
    assert "dab_medallion_dag" in report.checks_passed
    assert "dab_uc_compute_configured" in report.checks_passed
    assert "notebooks_uc_and_ansi_safe" in report.checks_passed


def test_governance_validator_catches_leaked_databricks_token(tmp_path: Path) -> None:
    (tmp_path / "sql").mkdir()
    (tmp_path / "sql" / "01_unity_catalog_governance.sql").write_text(
        "CREATE CATALOG x; CREATE SCHEMA s; CREATE VOLUME IF NOT EXISTS v; CREATE TABLE IF NOT EXISTS t; "
        "GRANT USE SCHEMA, SELECT ON SCHEMA s TO bi_service_principal; "
        "mask_raw_email etl_service_principals mask_email_hash SET MASK SET TAGS delta.enableChangeDataFeed",
        encoding="utf-8",
    )
    (tmp_path / "databricks.yml").write_text(
        "bronze_ingestion silver_cleaning gold_aggregations job_clusters: data_security_mode: USER_ISOLATION "
        "dev-azure: dev-aws: dev-gcp: token: dapi0123456789abcdef0123456789",
        encoding="utf-8",
    )
    report = validate_governance_artifacts(tmp_path)
    assert not report.is_valid
    assert any("OWASP A02" in e for e in report.errors)


def test_governance_validator_rejects_input_file_name_and_missing_set_mask(tmp_path: Path) -> None:
    (tmp_path / "sql").mkdir()
    (tmp_path / "notebooks").mkdir()
    (tmp_path / "sql" / "01_unity_catalog_governance.sql").write_text(
        "CREATE CATALOG x; CREATE SCHEMA s; GRANT USE SCHEMA, SELECT ON SCHEMA s TO bi_service_principal; mask_email_hash",
        encoding="utf-8",
    )
    (tmp_path / "databricks.yml").write_text(
        "bronze_ingestion silver_cleaning gold_aggregations adb-0000000000000000",
        encoding="utf-8",
    )
    (tmp_path / "notebooks" / "01_bronze_ingestion.py").write_text(
        "df = df.withColumn('_source_file', F.input_file_name())",
        encoding="utf-8",
    )
    report = validate_governance_artifacts(tmp_path)
    assert not report.is_valid
    assert any("SET MASK" in e for e in report.errors)
    assert any("USER_ISOLATION" in e for e in report.errors)
    assert any("input_file_name()" in e for e in report.errors)
