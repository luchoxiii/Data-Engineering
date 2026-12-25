"""Pruebas de seguridad OWASP Top 10 para 13-enterprise-data-governance (RBAC A01, Masking A02, CWE-20/22/400/1236)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from data_governance.access_control import AccessControlEngine, GovernanceAccessDeniedError
from data_governance.config import GovernanceConfig
from data_governance.pipeline import run_governance_audit
from data_governance.security import (
    check_file_size,
    mask_pii_value,
    safe_subpath,
    sanitize_csv_value,
    validate_identifier,
)
from data_governance.validator import validate_governance_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_owasp_a01_a02_rbac_deny_by_default_and_dynamic_pii_masking(tmp_path: Path) -> None:
    db_path = tmp_path / "rbac.db"
    engine = AccessControlEngine(PROJECT_ROOT / "policies" / "access_matrix.yaml", db_path)

    sample_rows = [
        {
            "customer_id": "CUST-0001",
            "customer_email": "ana.silva@synthetic.example",
            "phone_number": "+54-11-5555-0101",
        }
    ]

    # 1. bi_analyst: permitido en INTERNAL, BLOQUEADO en RESTRICTED_PII y en run_dq
    dec_ok = engine.evaluate("bi_analyst", "executive_revenue_mart", "INTERNAL", "read_masked")
    assert dec_ok.allowed is True
    with pytest.raises(GovernanceAccessDeniedError):
        engine.evaluate("bi_analyst", "crm_customers_raw", "RESTRICTED_PII", "read_masked", raise_on_deny=True)
    with pytest.raises(GovernanceAccessDeniedError):
        engine.evaluate("external_guest", "executive_revenue_mart", "INTERNAL", "read_masked", raise_on_deny=True)

    # 2. data_steward recibe PII dinámicamente enmascarado y NO puede hacer read_unmasked
    masked = engine.project_rows_for_role(
        "data_steward", "crm_customers_raw", "RESTRICTED_PII", "read_masked", sample_rows, ["customer_email", "phone_number"]
    )
    assert masked[0]["customer_email"] == "an***@synthetic.example"
    assert masked[0]["phone_number"] == "***0101"
    with pytest.raises(GovernanceAccessDeniedError):
        engine.project_rows_for_role(
            "data_steward", "crm_customers_raw", "RESTRICTED_PII", "read_unmasked", sample_rows, ["customer_email"]
        )

    # 3. Únicamente privacy_officer puede leer sin máscara (auditable)
    unmasked = engine.project_rows_for_role(
        "privacy_officer", "crm_customers_raw", "RESTRICTED_PII", "read_unmasked", sample_rows, ["customer_email"]
    )
    assert unmasked[0]["customer_email"] == "ana.silva@synthetic.example"

    # 4. Verificar bitácora inmutable de auditoría
    with closing(sqlite3.connect(db_path)) as conn:
        allows = conn.execute("SELECT COUNT(*) FROM audit_access_log WHERE decision = 'ALLOW'").fetchone()[0]
        denies = conn.execute("SELECT COUNT(*) FROM audit_access_log WHERE decision = 'DENY'").fetchone()[0]
    assert allows >= 3 and denies >= 3


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("=CMD()", "'=CMD()"),
        ("+SUM(1,2)", "'+SUM(1,2)"),
        ("-1+1", "'-1+1"),
        ("@HYPERLINK(\"x\")", "'@HYPERLINK(\"x\")"),
        ("\t=1", "'\t=1"),
        ("\r\n+1", "'\r\n+1"),
        ("\u00a0=1", "'\u00a0=1"),
        ("-inf", "'-inf"),
        (" -5.0", "' -5.0"),
        ("-42.50", "-42.50"),
    ],
)
def test_cwe1236_csv_formula_sanitization(raw: str, expected: str) -> None:
    assert sanitize_csv_value(raw) == expected


def test_cwe20_cwe22_cwe400_guards(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        validate_identifier("admin'; DROP TABLE audit_access_log;--", "role")
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "..", "etc", "passwd")

    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="vacío"):
        check_file_size(empty, max_mb=10)

    big = tmp_path / "big.csv"
    big.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede"):
        check_file_size(big, max_mb=1)

    assert mask_pii_value("user@example.com") == "us***@example.com"


def test_owasp_a05_cloud_mode_fails_fast_and_static_validator(tmp_path: Path) -> None:
    cfg = GovernanceConfig(
        governance_mode="cloud",
        catalog_dir=PROJECT_ROOT / "catalog",
        expectations_dir=PROJECT_ROOT / "expectations",
        policies_dir=PROJECT_ROOT / "policies",
        datasets_dir=PROJECT_ROOT / "data" / "datasets",
        governance_db_path=tmp_path / "gov.db",
        reports_dir=tmp_path / "rep",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(RuntimeError, match="GOVERNANCE_MODE='cloud'"):
        run_governance_audit(cfg)

    rep = validate_governance_artifacts(PROJECT_ROOT)
    assert rep.passed, f"Errores de seguridad/gobierno: {rep.errors}"
    assert "rbac_deny_by_default_and_retention_policies" in rep.checks_passed
    assert "zero_hardcoded_secrets_repo" in rep.checks_passed


def test_audit_log_immutability_classification_allowlist_and_formula_safe_masking(tmp_path: Path) -> None:
    db_path = tmp_path / "immutable_audit.db"
    engine = AccessControlEngine(PROJECT_ROOT / "policies" / "access_matrix.yaml", db_path)
    engine.evaluate("bi_analyst", "executive_revenue_mart", "INTERNAL", "read_masked")

    # La bitácora audit_access_log debe rechazar UPDATE y DELETE vía triggers SQLite
    with closing(sqlite3.connect(db_path)) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("UPDATE audit_access_log SET decision = 'ALLOW'")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("DELETE FROM audit_access_log")

    # Clasificaciones fuera de allowlist deben ser rechazadas (CWE-20)
    with pytest.raises(ValueError, match="Clasificación"):
        engine.evaluate("bi_analyst", "executive_revenue_mart", "TOP_SECRET\nINJECT", "read_masked")

    # Masking PII case-insensitive y seguro ante fórmulas CWE-1236
    projected = engine.project_rows_for_role(
        "data_steward",
        "crm_customers_raw",
        "RESTRICTED_PII",
        "read_masked",
        [{"customer_email": "=CMD()@evil.example"}],
        ["CUSTOMER_EMAIL"],
    )
    assert not projected[0]["customer_email"].startswith(("=", "+", "-", "@"))
    assert mask_pii_value("=SUM(1,2)@evil.example").startswith("SU***@")
