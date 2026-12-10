"""Pruebas de seguridad OWASP (A01/A02/A03/A04/A05) para 06-databricks-lakehouse."""

from __future__ import annotations

from pathlib import Path

import pytest

from lakehouse.config import UnityCatalogConfig
from lakehouse.security import (
    hash_pii_email,
    read_checked_csv,
    safe_table_path,
    sanitize_csv_value,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("layer", "table"),
    [
        ("../etc", "orders"),
        ("silver", "../../secret"),
        ("silver/sub", "orders"),
        ("BAD_LAYER", "orders"),
        ("silver", "orders; DROP TABLE x"),
    ],
)
def test_owasp_a01_blocks_delta_table_path_traversal(
    tmp_path: Path, layer: str, table: str
) -> None:
    """CWE-22: bloquea escapes de directorio en rutas de tablas Delta."""
    with pytest.raises(ValueError):
        safe_table_path(tmp_path / "lakehouse", layer, table)


def test_owasp_a02_pii_email_hashed_with_sha256() -> None:
    h1 = hash_pii_email("Ana.Lopez@Example.com ")
    h2 = hash_pii_email("ana.lopez@example.com")
    assert h1 == h2
    assert len(h1) == 64
    assert "ana.lopez" not in h1


def test_owasp_a03_csv_formula_injection_and_uc_identifiers() -> None:
    """CWE-1236 / CWE-20: neutraliza fórmulas (incluyendo saltos/Unicode/-inf) y valida identificadores UC."""
    assert sanitize_csv_value("=cmd|'/C calc'!A0").startswith("'=")
    assert sanitize_csv_value("  =1+1") == "'  =1+1"
    assert sanitize_csv_value("\n=CMD()") == "'\n=CMD()"
    assert sanitize_csv_value("\u00a0+SUM(1,2)") == "'\u00a0+SUM(1,2)"
    assert sanitize_csv_value("-inf") == "'-inf"
    assert sanitize_csv_value("  -2") == "'  -2"
    assert sanitize_csv_value("+SUM(1,2)") == "'+SUM(1,2)"
    assert sanitize_csv_value("-2") == "-2"

    with pytest.raises(ValueError, match="UC_CATALOG inválido"):
        UnityCatalogConfig(catalog="BAD; DROP CATALOG")


def test_owasp_a02_governance_scans_notebooks_for_leaked_secrets(tmp_path: Path) -> None:
    """CWE-798: validate_governance_artifacts detecta secretos filtrados en notebooks PySpark."""
    import shutil
    from lakehouse.security import validate_governance_artifacts

    shutil.copytree(PROJECT_ROOT / "sql", tmp_path / "sql")
    shutil.copy2(PROJECT_ROOT / "databricks.yml", tmp_path / "databricks.yml")
    nb_dir = tmp_path / "notebooks"
    nb_dir.mkdir()
    (nb_dir / "01_bronze_ingestion.py").write_text(
        'token = "dapi1234567890abcdef123456"\n', encoding="utf-8"
    )
    report = validate_governance_artifacts(tmp_path)
    assert not report.is_valid
    assert any("notebook" in e for e in report.errors)


def test_owasp_a04_rejects_oversized_landing_csv(tmp_path: Path) -> None:
    """CWE-400: protege la ingesta Bronze contra archivos que superen MAX_INPUT_FILE_MB."""
    huge = tmp_path / "huge.csv"
    huge.write_bytes(b"a" * (2 * 1024 * 1024))
    with pytest.raises(ValueError, match="excede el límite permitido"):
        read_checked_csv(huge, max_file_size_mb=1)


def test_owasp_a05_containerfile_uses_non_root_user() -> None:
    """CWE-250: Containerfile ejecuta como usuario no-root appuser."""
    cf = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in cf


def test_owasp_a01_quarantine_blocks_run_id_traversal(tmp_path: Path) -> None:
    """CWE-22: _save_quarantine bloquea traversal vía run_id."""
    import pandas as pd
    from lakehouse.silver import _save_quarantine

    df = pd.DataFrame([{"order_id": "LK-1", "rejection_reason": "test"}])
    with pytest.raises(ValueError, match="run_id inválido"):
        _save_quarantine(df, tmp_path, run_id="../../evil")
