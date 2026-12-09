"""Pruebas de seguridad OWASP (Top 10 / ASVS / Container Security) para 04-retail-data-warehouse."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from retail_dw.config import PostgresConfig, load_config
from retail_dw.transform import hash_pii_email, read_checked_csv, sanitize_csv_value, save_quarantine

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_owasp_a02_no_hardcoded_password_and_redacted_repr(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """CWE-798 / CWE-532: sin contraseña hardcodeada ni filtración en repr()."""
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    cfg = load_config(env_file=tmp_path / "missing.env")
    assert cfg.postgres.password == ""

    pg = PostgresConfig("localhost", 5432, "retail_dw", "dw_user", "S3cr3tPwd!", sslmode="require")
    assert "S3cr3tPwd!" not in repr(pg)
    assert "sslmode=require" in pg.dsn


def test_owasp_a02_pii_email_pseudonymized_sha256() -> None:
    """Protección PII: el email se normaliza y hashea con SHA-256 determinístico."""
    h1 = hash_pii_email("Ana.Martinez@Example.com ")
    h2 = hash_pii_email("ana.martinez@example.com")
    assert h1 == h2
    assert len(h1) == 64
    assert "ana.martinez" not in h1


def test_owasp_a03_csv_formula_injection_sanitized(tmp_path: Path) -> None:
    """CWE-1236: neutraliza fórmulas peligrosas al exportar cuarentena a CSV."""
    assert sanitize_csv_value("=cmd|'/C calc'!A0").startswith("'=")
    assert sanitize_csv_value("  =1+1") == "'  =1+1"
    assert sanitize_csv_value("+1+1") == "'+1+1"
    assert sanitize_csv_value("-1") == "-1"

    q_df = pd.DataFrame([{"sale_id": "W-1", "product_id": "=1+1"}])
    out = save_quarantine(q_df, tmp_path, run_id="sec-test")
    assert out is not None
    assert "'=1+1" in out.read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="run_id inválido"):
        save_quarantine(q_df, tmp_path, run_id="../escape")


def test_owasp_a04_rejects_oversized_operational_file(tmp_path: Path) -> None:
    """CWE-400: protege la lectura contra archivos que superen MAX_INPUT_FILE_MB."""
    big_csv = tmp_path / "big.csv"
    big_csv.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede el límite permitido"):
        read_checked_csv(big_csv, max_file_size_mb=1)


def test_owasp_a05_container_and_compose_hardening() -> None:
    """CWE-250 / Container Security: usuario no-root, loopback binding y no-new-privileges."""
    containerfile = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in containerfile

    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:" in compose
    assert "no-new-privileges:true" in compose
