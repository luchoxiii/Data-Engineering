"""Pruebas de seguridad OWASP Top 10 para 10-dataops-orchestration (CWE-1236, CWE-22, CWE-400, A02, A05)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from dataops_orchestration.config import DataOpsConfig, PostgresConfig
from dataops_orchestration.dataops_validator import validate_dataops_artifacts
from dataops_orchestration.pipeline import run_backfill, run_daily_dag
from dataops_orchestration.security import (
    check_file_size,
    hash_pii_email,
    mask_email_for_quarantine,
    safe_subpath,
    sanitize_csv_value,
    validate_email,
    validate_iso_date,
    validate_run_id,
    validate_webhook_url,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("=CMD|' /C calc'!A0", "'=CMD|' /C calc'!A0"),
        ("+SUM(1,2)", "'+SUM(1,2)"),
        ("-1+1", "'-1+1"),
        ("@HYPERLINK(\"http://x\")", "'@HYPERLINK(\"http://x\")"),
        ("\t=1+1", "'\t=1+1"),
        ("\r\n+1", "'\r\n+1"),
        ("\u00a0=2+2", "'\u00a0=2+2"),
        ("-inf", "'-inf"),
        ("  -42.5", "'  -42.5"),
        ("-42.5", "-42.5"),
        ("normal_text", "normal_text"),
    ],
)
def test_cwe1236_csv_formula_sanitization(raw: str, expected: str) -> None:
    assert sanitize_csv_value(raw) == expected


@pytest.mark.parametrize("bad_id", ["../evil", "run/../../etc", "a b", "run;rm -rf", ""])
def test_cwe22_run_id_rejects_traversal(bad_id: str) -> None:
    with pytest.raises(ValueError):
        validate_run_id(bad_id)


@pytest.mark.parametrize("bad_date", ["2025-02-29", "../2025-03-01", "2025/03/01", "2025-03-01;DROP"])
def test_cwe22_iso_date_rejects_malformed(bad_date: str) -> None:
    with pytest.raises(ValueError):
        validate_iso_date(bad_date)


def test_cwe22_safe_subpath_blocks_escape(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "..", "secret.txt")
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "a/../b")
    ok = safe_subpath(tmp_path, "orders_2025-03-01.csv")
    assert ok.is_relative_to(tmp_path.resolve())


def test_cwe400_file_size_and_backfill_range_limits(tmp_path: Path) -> None:
    empty = tmp_path / "empty.csv"
    empty.write_text("", encoding="utf-8")
    with pytest.raises(ValueError, match="vacío"):
        check_file_size(empty, max_mb=10)

    big = tmp_path / "big.csv"
    big.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede"):
        check_file_size(big, max_mb=1)

    cfg = DataOpsConfig(
        db_backend="sqlite",
        local_db_path=tmp_path / "d.db",
        postgres=PostgresConfig(),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(ValueError, match="366"):
        run_backfill(cfg, start_date="2024-01-01", end_date="2025-06-01")


def test_owasp_a02_pii_email_pseudonymized_in_warehouse(tmp_path: Path) -> None:
    cfg = DataOpsConfig(
        db_backend="sqlite",
        local_db_path=tmp_path / "pii.db",
        postgres=PostgresConfig(),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
    )
    run_daily_dag(cfg, logical_date="2025-03-01")
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        stored = [r[0] for r in conn.execute("SELECT customer_email_sha FROM orders_landing").fetchall()]
    assert stored
    assert all("@" not in val and len(val) == 64 for val in stored)
    assert hash_pii_email("  ANA.SILVA@RETAIL.EXAMPLE ") in stored


def test_owasp_a05_postgres_backend_fails_fast_without_secret(tmp_path: Path) -> None:
    cfg = DataOpsConfig(
        db_backend="postgres",
        local_db_path=tmp_path / "unused.db",
        postgres=PostgresConfig(password="replace_with_strong_secret"),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(RuntimeError, match="POSTGRES_PASSWORD"):
        run_daily_dag(cfg, logical_date="2025-03-01")


def test_owasp_a05_static_artifacts_hardened() -> None:
    report = validate_dataops_artifacts(PROJECT_ROOT)
    assert report.passed, f"Controles OWASP/DataOps fallidos: {report.errors}"
    for expected in (
        "airflow_dags_ast_and_best_practices",
        "airflow_dags_zero_hardcoded_secrets",
        "compose_hardened_owasp_a05",
        "dbt_profiles_env_var_only",
        "github_actions_ci_hardened_and_complete",
        "containerfile_rootless_appuser",
        "deploy_scripts_cwe78_validated",
        "zero_hardcoded_secrets_repo",
    ):
        assert expected in report.checks_passed


def test_owasp_a02_quarantine_masks_pii_emails(tmp_path: Path) -> None:
    cfg = DataOpsConfig(
        db_backend="sqlite",
        local_db_path=tmp_path / "pii_q.db",
        postgres=PostgresConfig(),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
    )
    run_daily_dag(cfg, logical_date="2025-03-01")
    q_file = tmp_path / "q" / "quarantine_2025-03-01.csv"
    content = q_file.read_text(encoding="utf-8")
    assert "bad.row@retail.example" not in content
    assert "ba***@retail.example" in content
    assert mask_email_for_quarantine("a@b.com") == "*@b.com".replace("@", "***@")
    assert not validate_email("@")
    assert validate_email("user.name@retail.example")


@pytest.mark.parametrize(
    "bad_url",
    [
        "http://hooks.example.com/alert",
        "https://169.254.169.254/latest/meta-data/",
        "https://127.0.0.1/hook",
        "https://localhost/hook",
        "https://[::ffff:127.0.0.1]/hook",
        "https://10.0.0.5/internal",
        "https://user:pass@hooks.example.com/alert",
        "file:///etc/passwd",
    ],
)
def test_owasp_a10_webhook_ssrf_blocked(bad_url: str) -> None:
    with pytest.raises(ValueError):
        validate_webhook_url(bad_url)
    with pytest.raises(ValueError):
        DataOpsConfig(
            db_backend="sqlite",
            local_db_path=PROJECT_ROOT / "tmp.db",
            postgres=PostgresConfig(),
            source_data_dir=PROJECT_ROOT / "data" / "source",
            quarantine_dir=PROJECT_ROOT / "tmp_q",
            project_root=PROJECT_ROOT,
            alert_webhook_url=bad_url,
        )


def test_owasp_a10_webhook_valid_https_allowed() -> None:
    assert validate_webhook_url("https://hooks.example.com/dataops") == "https://hooks.example.com/dataops"
    assert validate_webhook_url("") == ""


def test_owasp_a10_webhook_dns_rebinding_to_private_ip_blocked(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443))],
    )
    with pytest.raises(ValueError, match="DNS resolvió a IP no pública"):
        validate_webhook_url("https://evil-rebind.example.com/hook", verify_dns=True)

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    assert validate_webhook_url("https://hooks.example.com/hook", verify_dns=True) == "https://hooks.example.com/hook"

