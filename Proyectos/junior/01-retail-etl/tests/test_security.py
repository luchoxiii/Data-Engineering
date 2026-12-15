"""Pruebas de seguridad alineadas a OWASP Top 10 / ASVS / Container Security."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from retail_etl.config import DatabaseConfig, load_config
from retail_etl.extract import ExtractionError, extract_csv_files
from retail_etl.load import LoadError, connect_with_retries
from retail_etl.transform import sanitize_csv_value, save_quarantine, transform_sales

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_owasp_a02_no_hardcoded_default_password(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """CWE-798: no debe existir una contraseña por defecto hardcodeada en el código."""
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    cfg = load_config(env_file=tmp_path / "nonexistent.env")
    assert cfg.db.password == ""

    with pytest.raises(LoadError, match="POSTGRES_PASSWORD no está configurado"):
        connect_with_retries(cfg.db)


def test_owasp_a02_password_redacted_in_repr() -> None:
    """CWE-532: la contraseña nunca debe filtrarse en repr()/logs."""
    secret = "Sup3rS3cret!Pwd"
    db_cfg = DatabaseConfig(
        host="localhost",
        port=5432,
        dbname="retail_db",
        user="retail_user",
        password=secret,
        sslmode="require",
    )
    assert secret not in repr(db_cfg)
    assert "sslmode=require" in db_cfg.dsn


def test_owasp_a02_rejects_invalid_sslmode() -> None:
    """CWE-319: rechaza modos SSL inválidos."""
    with pytest.raises(ValueError, match="POSTGRES_SSLMODE inválido"):
        DatabaseConfig(
            host="localhost",
            port=5432,
            dbname="retail_db",
            user="retail_user",
            password="pwd",
            sslmode="invalid_mode",
        )


def test_owasp_a03_csv_formula_injection_sanitized(tmp_path: Path) -> None:
    """CWE-1236: fórmulas peligrosas en cuarentena se neutralizan sin romper números negativos."""
    assert sanitize_csv_value("=cmd|'/C calc'!A0") == "'=cmd|'/C calc'!A0"
    assert sanitize_csv_value("  =1+1") == "'  =1+1"
    assert sanitize_csv_value("+SUM(1,2)") == "'+SUM(1,2)"
    assert sanitize_csv_value("@HYPERLINK(\"http://evil\")") == "'@HYPERLINK(\"http://evil\")"
    assert sanitize_csv_value("-cmd|' /C calc'!A0") == "'-cmd|' /C calc'!A0"
    assert sanitize_csv_value("-2") == "-2"

    quarantine_df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-EVIL",
                "product_name": "=1+1",
                "quantity": "-2",
                "rejection_reason": "invalid_quantity",
            }
        ]
    )
    out = save_quarantine(quarantine_df, tmp_path, run_id="sec-test")
    assert out is not None
    content = out.read_text(encoding="utf-8")
    assert "'=1+1" in content

    with pytest.raises(ValueError, match="run_id inválido"):
        save_quarantine(quarantine_df, tmp_path, run_id="../../evil")


def test_owasp_a04_rejects_oversized_file_and_oversized_fields(tmp_path: Path) -> None:
    """CWE-400: protege contra archivos excesivos y campos más largos que VARCHAR."""
    big_csv = tmp_path / "big.csv"
    big_csv.write_bytes(b"a" * (2 * 1024 * 1024))  # 2 MB
    with pytest.raises(ExtractionError, match="excede el límite permitido"):
        extract_csv_files(big_csv, max_file_size_mb=1)

    df = pd.DataFrame(
        [
            {
                "transaction_id": "T" * 80,  # > VARCHAR(50)
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "10.00",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            }
        ]
    )
    result = transform_sales(df)
    assert result.valid_df.empty
    assert "too_long_transaction_id" in result.quarantine_df.iloc[0]["rejection_reason"]


def test_owasp_a05_container_and_compose_hardening() -> None:
    """CWE-250 / Container Security: usuario no-root, loopback binding y no-new-privileges."""
    containerfile = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in containerfile

    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:" in compose
    assert "no-new-privileges:true" in compose


def test_exact_duplicate_csv_headers_rejected_before_pandas(tmp_path: Path) -> None:
    from retail_etl.extract import ExtractionError, extract_csv_files

    dup_csv = tmp_path / "exact_dup.csv"
    dup_csv.write_text(
        "transaction_id,transaction_id,sale_date,store_id,customer_id,product_id,product_name,category,quantity,unit_price,discount_pct,payment_method\n"
        "T1,T2,2025-01-01,S1,C1,P1,Item,Cat,1,10.0,0,card\n",
        encoding="utf-8",
    )
    with pytest.raises(ExtractionError, match="duplicadas"):
        extract_csv_files(dup_csv)


def test_gcp_cloud_sql_unix_socket_and_sslrootcert_dsn() -> None:
    from retail_etl.config import DatabaseConfig

    # Cloud Run Job + Cloud SQL Unix socket no debe fallar con sslmode=require
    cloud_sql_unix = DatabaseConfig(
        host="/cloudsql/demo-proj:us-central1:pg-inst",
        port=5432,
        dbname="retail_db",
        user="retail_user",
        password="secret",
        sslmode="require",
    )
    assert "sslmode=disable" in cloud_sql_unix.dsn
    assert "/cloudsql/demo-proj:us-central1:pg-inst" in cloud_sql_unix.dsn

    # Cloud SQL Public IP con verify-ca + server-ca.pem
    cloud_sql_tls = DatabaseConfig(
        host="34.10.20.30",
        port=5432,
        dbname="retail_db",
        user="retail_user",
        password="secret",
        sslmode="verify-ca",
        sslrootcert="/certs/server-ca.pem",
    )
    assert "sslmode=verify-ca" in cloud_sql_tls.dsn
    assert "sslrootcert=/certs/server-ca.pem" in cloud_sql_tls.dsn
