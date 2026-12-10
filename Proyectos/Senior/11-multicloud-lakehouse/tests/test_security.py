"""Pruebas de seguridad OWASP Top 10 para 11-multicloud-lakehouse (RBAC A01, PII A02, CWE-1236/22/400, IaC A05)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from multicloud_lakehouse.catalog import AccessDeniedError, FederatedCatalog
from multicloud_lakehouse.config import CloudEndpointsConfig, MultiCloudConfig
from multicloud_lakehouse.pipeline import run_multicloud_lakehouse
from multicloud_lakehouse.security import (
    check_file_size,
    hash_pii_email,
    safe_subpath,
    sanitize_csv_value,
    validate_iso_date,
    validate_run_id,
)
from multicloud_lakehouse.table_formats import read_open_table_version
from multicloud_lakehouse.validator import validate_multicloud_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_owasp_a01_rbac_blocks_unauthorized_roles_and_logs_audit(tmp_path: Path) -> None:
    cfg = MultiCloudConfig(
        execution_mode="local",
        table_format_mode="both",
        sources_dir=PROJECT_ROOT / "data" / "sources",
        lakehouse_root_dir=tmp_path / "lh",
        catalog_db_path=tmp_path / "cat.db",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
        cloud=CloudEndpointsConfig(),
    )
    # bi_analyst no puede escribir en Bronze/Silver/Gold (Deny-by-Default)
    with pytest.raises(AccessDeniedError):
        run_multicloud_lakehouse(cfg, actor_role="bi_analyst")

    with pytest.raises(AccessDeniedError):
        run_multicloud_lakehouse(cfg, actor_role="external_guest")

    cat = FederatedCatalog(cfg.catalog_db_path, cfg.catalog_name)
    cat.authorize("bi_analyst", "gold", "read")
    cat.authorize("auditor", "catalog", "read_lineage")

    with closing(sqlite3.connect(cfg.catalog_db_path)) as conn:
        denies = conn.execute("SELECT COUNT(*) FROM audit_access_log WHERE decision = 'DENY'").fetchone()[0]
        allows = conn.execute("SELECT COUNT(*) FROM audit_access_log WHERE decision = 'ALLOW'").fetchone()[0]
    assert denies >= 2
    assert allows >= 2


def test_owasp_a02_zero_plaintext_pii_in_bronze_silver_and_quarantine(tmp_path: Path) -> None:
    cfg = MultiCloudConfig(
        execution_mode="local",
        table_format_mode="both",
        sources_dir=PROJECT_ROOT / "data" / "sources",
        lakehouse_root_dir=tmp_path / "lh",
        catalog_db_path=tmp_path / "cat.db",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
        cloud=CloudEndpointsConfig(),
    )
    run_multicloud_lakehouse(cfg)

    bronze_rows = read_open_table_version(tmp_path / "lh" / "bronze" / "orders_raw").to_pylist()
    assert all("alice.chen@northstar.example" not in str(r) for r in bronze_rows)

    silver_rows = read_open_table_version(tmp_path / "lh" / "silver" / "orders_unified").to_pylist()
    assert all("@" not in r["customer_email_sha"] and len(r["customer_email_sha"]) == 64 for r in silver_rows)
    assert any(r["customer_email_sha"] == hash_pii_email("alice.chen@northstar.example") for r in silver_rows)

    q_content = (tmp_path / "q" / "quarantine_multicloud.csv").read_text(encoding="utf-8")
    assert "evil.aws@northstar.example" not in q_content
    assert "ev***@northstar.example" in q_content
    assert "'=CMD|' /C calc'!A0" in q_content
    assert "'+SUM(1,2)" in q_content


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


def test_cwe22_path_traversal_and_date_guards(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "..", "etc", "passwd")
    with pytest.raises(ValueError):
        validate_run_id("../evil")
    with pytest.raises(ValueError):
        validate_iso_date("2025-02-29")


def test_cwe400_file_size_duplicate_headers_and_overflow(tmp_path: Path) -> None:
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="vacío"):
        check_file_size(empty, max_mb=10)

    big = tmp_path / "big.csv"
    big.write_bytes(b"x" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede"):
        check_file_size(big, max_mb=1)

    # Encabezado duplicado debe ser rechazado
    src = tmp_path / "dup_src"
    (src / "aws_s3").mkdir(parents=True)
    (src / "aws_s3" / "dup.csv").write_text(
        "order_id,ORDER_ID,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
        "A,B,2025-03-01,C1,a@example.com,EUROPE,cloud_hardware,1,10,0,USD,completed,2025-03-01T00:00:00Z,ok\n",
        encoding="utf-8",
    )
    cfg = MultiCloudConfig(
        execution_mode="local",
        table_format_mode="both",
        sources_dir=src,
        lakehouse_root_dir=tmp_path / "lh",
        catalog_db_path=tmp_path / "cat.db",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
        cloud=CloudEndpointsConfig(),
    )
    with pytest.raises(ValueError, match="duplicados"):
        run_multicloud_lakehouse(cfg)


def test_owasp_a05_cloud_mode_fails_fast_and_terraform_hardened(tmp_path: Path) -> None:
    cfg = MultiCloudConfig(
        execution_mode="cloud",
        table_format_mode="both",
        sources_dir=PROJECT_ROOT / "data" / "sources",
        lakehouse_root_dir=tmp_path / "lh",
        catalog_db_path=tmp_path / "cat.db",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
        cloud=CloudEndpointsConfig(),
    )
    with pytest.raises(RuntimeError, match="EXECUTION_MODE='cloud'"):
        run_multicloud_lakehouse(cfg)

    report = validate_multicloud_artifacts(PROJECT_ROOT)
    assert report.passed, f"Controles IaC/OWASP fallidos: {report.errors}"
    for expected in (
        "terraform_aws_s3_kms_and_public_block",
        "terraform_azure_adls_hns_tls12_private",
        "terraform_gcp_gcs_uniform_and_sa_least_privilege",
        "terraform_governance_catalog_uniform_rbac",
        "containerfile_rootless_appuser",
        "deploy_scripts_cwe78_validated",
        "zero_hardcoded_cloud_secrets",
    ):
        assert expected in report.checks_passed


def test_cwe20_cloud_identifiers_and_rbac_role_allowlists(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="AWS_S3_BUCKET"):
        CloudEndpointsConfig(aws_s3_bucket="../evil-bucket")
    with pytest.raises(ValueError, match="AZURE_STORAGE_ACCOUNT"):
        CloudEndpointsConfig(azure_storage_account="BAD_UPPER!")
    with pytest.raises(ValueError, match="GCP_PROJECT_ID"):
        CloudEndpointsConfig(gcp_project_id="bad;rm -rf")

    cat = FederatedCatalog(tmp_path / "rbac.db", "enterprise_multicloud_catalog")
    with pytest.raises(ValueError, match="Identificador RBAC inválido"):
        cat.authorize("admin'; DROP TABLE access_policies;--", "gold", "read")

