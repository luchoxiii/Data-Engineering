"""Pruebas de seguridad alineadas a OWASP Top 10 / ASVS / Container Security."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from gcp_data_lake.config import GCPConfig
from gcp_data_lake.ingest_raw import IngestError, ingest_to_raw
from gcp_data_lake.storage import LocalStorageBackend, validate_object_key
from gcp_data_lake.transform_parquet import (
    sanitize_csv_value,
    save_quarantine,
    transform_raw_to_parquet,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "malicious_key",
    [
        "../secret.env",
        "raw/../../etc/passwd",
        "raw\\orders\\evil.csv",
        "raw/orders/\x00evil.csv",
        "C:/Windows/System32/drivers/etc/hosts",
        "",
        "/",
    ],
)
def test_owasp_a01_storage_blocks_path_traversal(tmp_path: Path, malicious_key: str) -> None:
    """CWE-22: bloquea escapes de directorio en claves de almacenamiento."""
    storage = LocalStorageBackend(tmp_path / "lake")

    with pytest.raises(ValueError):
        validate_object_key(malicious_key)

    with pytest.raises(ValueError):
        storage.upload_bytes(malicious_key, b"payload")

    with pytest.raises(ValueError):
        storage.delete_prefix(malicious_key)


def test_owasp_a01_quarantines_hive_partition_path_injection(tmp_path: Path) -> None:
    """CWE-22: valores maliciosos en `category` no pueden inyectar rutas Hive."""
    storage = LocalStorageBackend(tmp_path / "lake")
    storage.upload_bytes(
        "raw/orders/ingestion_date=2025-03-01/evil.json",
        (
            b'[{"order_id":"ORD-EVIL","order_date":"2025-03-01","customer_id":"C-1",'
            b'"product_id":"SKU-1","product_name":"Prod","category":"../../raw/orders",'
            b'"channel":"web","quantity":1,"unit_price":10.0,"currency":"USD"}]'
        ),
    )

    result = transform_raw_to_parquet(storage)
    assert result.rows_valid == 0
    assert result.rows_quarantined == 1
    assert result.parquet_keys == []
    assert "invalid_category_format" in result.quarantine_df.iloc[0]["rejection_reason"]


def test_owasp_a03_csv_formula_injection_sanitized(tmp_path: Path) -> None:
    """CWE-1236: neutraliza fórmulas peligrosas al exportar cuarentena a CSV."""
    assert sanitize_csv_value("=IMPORTXML(\"http://evil\",\"//a\")").startswith("'=")
    assert sanitize_csv_value(" =1+1") == "' =1+1"
    assert sanitize_csv_value("+1+1") == "'+1+1"
    assert sanitize_csv_value("-1") == "-1"

    q_df = pd.DataFrame([{"order_id": "ORD-1", "product_name": "=cmd|' /C calc'!A0"}])
    out = save_quarantine(q_df, tmp_path, run_id="sec-test")
    assert out is not None
    assert "'=cmd" in out.read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="run_id inválido"):
        save_quarantine(q_df, tmp_path, run_id="../../evil")


def test_owasp_a03_validates_gcp_identifiers() -> None:
    """CWE-20: rechaza identificadores GCP/BigQuery malformados o con caracteres de inyección."""
    with pytest.raises(ValueError, match="GCP_PROJECT_ID inválido"):
        GCPConfig("bad project; DROP", "US", "valid-bucket", "ds", "tbl", "ext")

    with pytest.raises(ValueError, match="BQ_TABLE inválido"):
        GCPConfig("valid-project-1", "US", "valid-bucket", "ds", "tbl; DROP TABLE x", "ext")


def test_owasp_a04_rejects_oversized_source_file(tmp_path: Path) -> None:
    """CWE-400: protege la ingesta contra archivos que excedan el límite configurado."""
    big_csv = tmp_path / "huge.csv"
    big_csv.write_bytes(b"a" * (2 * 1024 * 1024))
    storage = LocalStorageBackend(tmp_path / "lake")

    with pytest.raises(IngestError, match="excede el límite permitido"):
        ingest_to_raw(big_csv, storage, max_file_size_mb=1)

    storage.upload_bytes("raw/orders/ingestion_date=2025-03-01/huge.csv", b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede el límite permitido"):
        transform_raw_to_parquet(storage, max_file_size_mb=1)


def test_owasp_a05_container_hardening_and_least_privilege_scripts() -> None:
    """CWE-250 / A01: contenedor no-root, public-access-prevention y GRANT por dataset."""
    containerfile = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in containerfile

    setup_ps1 = (PROJECT_ROOT / "scripts" / "setup_gcp.ps1").read_text(encoding="utf-8")
    assert "--public-access-prevention" in setup_ps1
    assert "ON SCHEMA" in setup_ps1
