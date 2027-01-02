"""Pruebas de seguridad OWASP para Proyecto 23: fail-closed snowflake mode, Luhn anti-PAN, CWE-22, CWE-1236, CWE-20."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from snowflake_elt.config import SnowflakeConnectionSettings, SnowflakeEltConfig
from snowflake_elt.pipeline import run_snowflake_elt
from snowflake_elt.security import (
    authorize_action,
    contains_pan_luhn,
    hash_pii_email,
    redact_pii_text,
    safe_subpath,
    sanitize_csv_value,
    sanitize_log_text,
    scan_for_secrets,
    sha256_file,
    validate_outbound_url,
    validate_run_id,
    validate_sql_identifier,
    verify_file_sha256,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_fail_closed_snowflake_cloud_mode_requires_connector_and_env(tmp_path: Path) -> None:
    cfg = SnowflakeEltConfig(
        execution_mode="snowflake",
        environment="prod",
        target_lag="5 minutes",
        stage_dir=tmp_path / "stage",
        warehouse_db_path=tmp_path / "sf.db",
        parquet_dir=tmp_path / "pq",
        exports_dir=tmp_path / "exp",
        sql_blueprint_path=PROJECT_ROOT / "sql" / "01_snowflake_elt_objects.sql",
        project_root=PROJECT_ROOT,
        snowflake=SnowflakeConnectionSettings(
            account="replace_with_account_locator",
            user="",
            role="ROLE_ELT_TRANSFORM",
            warehouse="WH_ELT_TRANSFORM",
            database="RETAIL_ELT_DB",
            schema="ANALYTICS",
            auth_configured=False,
        ),
    )
    with pytest.raises(RuntimeError, match="fail-closed"):
        run_snowflake_elt(cfg)


def test_pan_luhn_row_quarantined_and_redacted(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage_pan"
    stage_dir.mkdir()
    (stage_dir / "pan.csv").write_text(
        "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
        "4532015112830366,2026-03-01,2026-03-01T10:00:00Z,LATAM,USD,COMPLETED,1,100.00,0.00,pan@example.com\n",
        encoding="utf-8",
    )
    cfg = SnowflakeEltConfig(
        execution_mode="local",
        environment="dev",
        target_lag="5 minutes",
        stage_dir=stage_dir,
        warehouse_db_path=tmp_path / "sf.db",
        parquet_dir=tmp_path / "pq",
        exports_dir=tmp_path / "exp",
        sql_blueprint_path=PROJECT_ROOT / "sql" / "01_snowflake_elt_objects.sql",
        project_root=PROJECT_ROOT,
        snowflake=SnowflakeConnectionSettings("", "", "R", "W", "D", "S", False),
    )
    res = run_snowflake_elt(cfg, run_id="sf-pan-1")
    assert res.copy_into.rows_loaded_raw == 0
    assert res.copy_into.rows_quarantined == 1
    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        reason, payload = conn.execute("SELECT error_reason, raw_payload_redacted FROM quarantine_orders").fetchone()
    assert reason == "PAN_DETECTED_LUHN"
    assert "[REDACTED_PAN]" in payload
    assert not contains_pan_luhn(payload)


def test_sanitize_csv_value_cwe1236_and_preserves_negative_numbers() -> None:
    assert sanitize_csv_value("=IMPORTXML()") == "'=IMPORTXML()"
    assert sanitize_csv_value("  @SUM(A1)") == "'  @SUM(A1)"
    assert sanitize_csv_value("+100") == "'+100"
    assert sanitize_csv_value("-125.50") == "-125.50"
    assert sanitize_csv_value(" -125.50") == "' -125.50"


def test_safe_subpath_blocks_cwe22(tmp_path: Path) -> None:
    ok = safe_subpath(tmp_path, "gold", "dt.parquet")
    assert ok.is_relative_to(tmp_path.resolve())
    with pytest.raises(ValueError, match="inseguro"):
        safe_subpath(tmp_path, "..", "escape.csv")


def test_pii_hash_redaction_and_cwe20_config_validation(tmp_path: Path) -> None:
    assert hash_pii_email("USER@SF.IO") == hash_pii_email("user@sf.io")
    assert "[REDACTED_SECRET]" in redact_pii_text("bearer abcdefghijklmnop123")
    with pytest.raises(ValueError, match="run_id"):
        validate_run_id("../drop")
    with pytest.raises(ValueError, match="DYNAMIC_TABLE_TARGET_LAG"):
        SnowflakeEltConfig(
            execution_mode="local",
            environment="dev",
            target_lag="1; DROP TABLE x",
            stage_dir=tmp_path,
            warehouse_db_path=tmp_path / "sf.db",
            parquet_dir=tmp_path / "pq",
            exports_dir=tmp_path / "exp",
            sql_blueprint_path=PROJECT_ROOT / "sql" / "01_snowflake_elt_objects.sql",
            project_root=PROJECT_ROOT,
            snowflake=SnowflakeConnectionSettings("", "", "R", "W", "D", "S", False),
        )


def test_rbac_deny_by_default_owasp_a01() -> None:
    authorize_action("bi_analyst", "read_dynamic_tables")
    authorize_action("bi_analyst", "read_gold")
    authorize_action("data_engineer", "run_elt")
    authorize_action("data_engineer", "read_quarantine_redacted")
    authorize_action("admin", "manage_governance")

    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("bi_analyst", "run_elt")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("data_engineer", "manage_governance")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("public", "read_gold")
    with pytest.raises(PermissionError, match="Deny-by-Default"):
        authorize_action("admin", "drop_warehouse")


def test_safe_subpath_blocks_symlink_escape_cwe59(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "stage_root"
    root.mkdir()
    outside = tmp_path / "outside.csv"
    outside.write_text("secret", encoding="utf-8")
    link = root / "evil_link.csv"
    try:
        link.symlink_to(outside)
    except (OSError, NotImplementedError):
        orig_is_symlink = Path.is_symlink
        monkeypatch.setattr(
            Path,
            "is_symlink",
            lambda self: True if self.name == "evil_link.csv" else orig_is_symlink(self),
        )

    with pytest.raises(ValueError, match="CWE-59"):
        safe_subpath(root, "evil_link.csv")


def test_safe_subpath_symlink_check_deterministic(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "stage_det"
    root.mkdir()
    target_name = "linked_gold"
    orig_is_symlink = Path.is_symlink

    def fake_is_symlink(self: Path) -> bool:
        if self.name == target_name:
            return True
        return orig_is_symlink(self)

    monkeypatch.setattr(Path, "is_symlink", fake_is_symlink)
    with pytest.raises(ValueError, match="CWE-59"):
        safe_subpath(root, target_name, "dt.parquet")


def test_scan_for_secrets_owasp_a02() -> None:
    assert scan_for_secrets("COPY INTO loaded 10 rows") == []
    assert scan_for_secrets("password=replace_with_keypair") == []
    assert scan_for_secrets("AWS key AKIAIOSFODNN7EXAMPLE leaked")
    assert scan_for_secrets("token ghp_1234567890abcdef1234")
    assert scan_for_secrets("-----BEGIN EC PRIVATE KEY-----")
    assert scan_for_secrets("access_token='live_sf_token_123456'")


def test_validate_sql_identifier_owasp_a03() -> None:
    assert validate_sql_identifier("DT_GOLD_DAILY_REVENUE") == "DT_GOLD_DAILY_REVENUE"
    assert validate_sql_identifier(" silver_orders ") == "silver_orders"
    for bad in ("", "0raw", "RAW_ORDERS; DROP DATABASE RETAIL_ELT_DB", "tbl-name", "db.tbl", "z" * 65):
        with pytest.raises(ValueError, match="CWE-89"):
            validate_sql_identifier(bad)


def test_sha256_integrity_verification_owasp_a08(tmp_path: Path) -> None:
    stage_file = tmp_path / "orders_20260301.csv"
    stage_file.write_bytes(b"order_id,amount\nORD-1,100.00\n")
    digest = sha256_file(stage_file)
    assert len(digest) == 64
    assert verify_file_sha256(stage_file, digest) is True
    assert verify_file_sha256(stage_file, digest.upper()) is True
    assert verify_file_sha256(stage_file, "a" * 64) is False
    assert verify_file_sha256(stage_file, "short") is False


def test_sanitize_log_text_owasp_a09() -> None:
    forged = "copy_into=ok\r\nFAKE_AUDIT | dropped=0\x00\x07"
    cleaned = sanitize_log_text(forged)
    assert "\r" not in cleaned
    assert "\n" not in cleaned
    assert "\x00" not in cleaned
    assert "\\r\\n" in cleaned
    assert len(sanitize_log_text("S" * 800, max_len=100)) == 100


def test_validate_outbound_url_ssrf_owasp_a10(monkeypatch: pytest.MonkeyPatch) -> None:
    ok = validate_outbound_url(
        "https://xy12345.us-east-1.snowflakecomputing.com/session/v1",
        allowed_hosts=frozenset({"xy12345.us-east-1.snowflakecomputing.com"}),
    )
    assert ok.startswith("https://")

    for bad_url in (
        "http://xy12345.us-east-1.snowflakecomputing.com/",
        "https://169.254.169.254/latest/meta-data/",
        "https://127.0.0.1/stage",
        "https://10.0.0.5/internal",
        "https://localhost/snowflake",
        "https://db.local/query",
        "https://user:pass@xy12345.us-east-1.snowflakecomputing.com/",
        "https://[::1]/local",
    ):
        with pytest.raises(ValueError, match="CWE-918"):
            validate_outbound_url(bad_url)

    with pytest.raises(ValueError, match="CWE-918"):
        validate_outbound_url(
            "https://attacker.example.net/steal",
            allowed_hosts=frozenset({"xy12345.us-east-1.snowflakecomputing.com"}),
        )

    monkeypatch.setattr(
        "snowflake_elt.security.socket.getaddrinfo",
        lambda host, port, type=0: [(2, 1, 6, "", ("169.254.169.254", 443))],
    )
    with pytest.raises(ValueError, match="CWE-918"):
        validate_outbound_url("https://rebind.example.net/stage", resolve_dns=True)
