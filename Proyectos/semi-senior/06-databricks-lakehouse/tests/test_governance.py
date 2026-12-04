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
    assert "dab_medallion_dag" in report.checks_passed


def test_governance_validator_catches_leaked_databricks_token(tmp_path: Path) -> None:
    (tmp_path / "sql").mkdir()
    (tmp_path / "sql" / "01_unity_catalog_governance.sql").write_text(
        "CREATE CATALOG x; CREATE SCHEMA s; GRANT USE SCHEMA, SELECT ON SCHEMA s TO bi_service_principal; mask_email_hash",
        encoding="utf-8",
    )
    (tmp_path / "databricks.yml").write_text(
        "bronze_ingestion silver_cleaning gold_aggregations token: dapi0123456789abcdef0123456789",
        encoding="utf-8",
    )
    report = validate_governance_artifacts(tmp_path)
    assert not report.is_valid
    assert any("OWASP A02" in e for e in report.errors)
