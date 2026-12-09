"""Pruebas de seguridad OWASP (Top 10 / ASVS / Container Security) para 03-azure-data-factory."""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from adf_integration.adf_validator import validate_adf_directory
from adf_integration.adls_storage import LocalADLSBackend, validate_adls_path
from adf_integration.config import AzureConfig
from adf_integration.transform import sanitize_csv_value, save_quarantine, transform_sales_csv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    "malicious_path",
    [
        "../secret.env",
        "raw/../../etc/passwd",
        "raw\\sales\\evil.csv",
        "raw/sales/\x00evil.csv",
        "C:/Windows/System32/config",
        "",
        "/",
    ],
)
def test_owasp_a01_blocks_adls_path_traversal(tmp_path: Path, malicious_path: str) -> None:
    """CWE-22: bloquea escapes de directorio en rutas ADLS."""
    with pytest.raises(ValueError):
        validate_adls_path(malicious_path)

    adls = LocalADLSBackend(tmp_path / "adls")
    with pytest.raises(ValueError):
        adls._to_path(malicious_path)


def test_owasp_a02_adf_validator_blocks_hardcoded_secrets_and_weak_tls(tmp_path: Path) -> None:
    """CWE-798 / CWE-319: bloquea secretos en claro y SQL sin TLS estricto en Linked Services."""
    for sub in ("linked_services", "datasets", "pipelines", "triggers"):
        (tmp_path / sub).mkdir()

    (tmp_path / "linked_services" / "ls_insecure.json").write_text(
        json.dumps(
            {
                "name": "ls_insecure",
                "properties": {
                    "type": "AzureSqlDatabase",
                    "typeProperties": {
                        "connectionString": "Server=tcp:x;Password=Hardcoded123!;",
                        "encrypt": "optional",
                        "trustServerCertificate": True,
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    report = validate_adf_directory(tmp_path)
    assert not report.is_valid
    assert any("OWASP A02" in e and "credencial en claro" in e for e in report.errors)
    assert any("encrypt='mandatory'" in e for e in report.errors)
    assert any("trustServerCertificate=false" in e for e in report.errors)


def test_owasp_a03_csv_formula_injection_sanitized(tmp_path: Path) -> None:
    """CWE-1236: neutraliza fórmulas ejecutables en Excel al exportar cuarentena."""
    assert sanitize_csv_value("=cmd|'/C calc'!A0").startswith("'=")
    assert sanitize_csv_value("  +1+1") == "'  +1+1"
    assert sanitize_csv_value("+SUM(1,2)") == "'+SUM(1,2)"
    assert sanitize_csv_value("-5") == "-5"

    q_df = pd.DataFrame([{"sale_id": "ADF-1", "region": "=1+1"}])
    out = save_quarantine(q_df, tmp_path, run_id="sec-test")
    assert out is not None
    assert "'=1+1" in out.read_text(encoding="utf-8")

    with pytest.raises(ValueError, match="run_id inválido"):
        save_quarantine(q_df, tmp_path, run_id="../escape")


def test_owasp_a03_validates_azure_identifiers() -> None:
    """CWE-20: rechaza identificadores Azure malformados o con inyección."""
    with pytest.raises(ValueError, match="AZURE_STORAGE_ACCOUNT inválido"):
        AzureConfig("BAD_ACCOUNT!", "datalake", "srv.database.windows.net", "db")

    with pytest.raises(ValueError, match="AZURE_SQL_DATABASE inválido"):
        AzureConfig("stretail01", "datalake", "srv.database.windows.net", "db; DROP TABLE x")


def test_owasp_a04_rejects_oversized_file_and_oversized_fields(tmp_path: Path) -> None:
    """CWE-400: límite de tamaño de archivo y longitud NVARCHAR."""
    big_csv = tmp_path / "huge.csv"
    big_csv.write_bytes(b"a" * (2 * 1024 * 1024))
    adls = LocalADLSBackend(tmp_path / "adls")
    with pytest.raises(ValueError, match="excede el límite permitido"):
        adls.copy_to_raw(big_csv, processing_date=date(2025, 2, 28), max_file_size_mb=1)

    long_csv = tmp_path / "long_field.csv"
    long_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        f"{'S' * 70},2025-02-28,Norte,ST-1,SKU-1,1,10.0\n",
        encoding="utf-8",
    )
    res = transform_sales_csv(long_csv, date(2025, 2, 28), "raw/sales/long_field.csv")
    assert res.valid_df.empty
    assert "too_long_sale_id" in res.quarantine_df.iloc[0]["rejection_reason"]


def test_owasp_a05_container_compose_and_azure_script_hardening() -> None:
    """CWE-250 / A01 / A05: usuario no-root, loopback binding, no-new-privileges y TLS 1.2."""
    containerfile = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in containerfile

    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:" in compose
    assert "no-new-privileges:true" in compose

    setup_ps1 = (PROJECT_ROOT / "scripts" / "setup_azure.ps1").read_text(encoding="utf-8")
    assert "--min-tls-version TLS1_2" in setup_ps1
    assert "--allow-blob-public-access false" in setup_ps1
    assert "--https-only true" in setup_ps1
