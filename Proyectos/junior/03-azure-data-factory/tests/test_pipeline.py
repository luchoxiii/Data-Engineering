"""Pruebas end-to-end del pipeline parametrizado (ADLS Gen2 local + SQL idempotente + auditoría)."""

from __future__ import annotations

import sqlite3
from datetime import date
from pathlib import Path

import pytest

from adf_integration.config import ADFPipelineConfig, AzureConfig
from adf_integration.pipeline import run_local_adf_pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_config(tmp_path: Path) -> ADFPipelineConfig:
    return ADFPipelineConfig(
        execution_mode="local",
        azure=AzureConfig(
            storage_account="stretailadfdev01",
            storage_container="datalake",
            sql_server="sql-retail-adf-dev.database.windows.net",
            sql_database="sqldb-retail-dw",
        ),
        adf_dir=PROJECT_ROOT / "adf",
        source_data_dir=PROJECT_ROOT / "data" / "source",
        local_adls_dir=tmp_path / "adls",
        local_sqlite_path=tmp_path / "local.db",
        quarantine_dir=tmp_path / "quarantine",
    )


def test_local_adf_pipeline_is_idempotent_and_audits_runs(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    run1 = run_local_adf_pipeline(cfg, processing_date=date(2025, 2, 28))
    run2 = run_local_adf_pipeline(cfg, processing_date=date(2025, 2, 28))

    # 8 filas en sales_daily.csv: 3 inválidas (fecha, store_code nulo, qty=-5), 1 duplicado -> 4 válidas
    assert run1.status == "SUCCEEDED"
    assert run1.rows_read == 8
    assert run1.rows_quarantined == 3
    assert run1.rows_loaded == 4
    assert run2.status == "SUCCEEDED"
    assert run2.rows_loaded == 4

    with sqlite3.connect(cfg.local_sqlite_path) as conn:
        curated_count = conn.execute("SELECT COUNT(*) FROM sales_curated").fetchone()[0]
        runs_count = conn.execute(
            "SELECT COUNT(*) FROM pipeline_runs WHERE status = 'SUCCEEDED'"
        ).fetchone()[0]

    assert curated_count == 4
    assert runs_count == 2


def test_local_adf_pipeline_records_failed_run(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    with pytest.raises(FileNotFoundError):
        run_local_adf_pipeline(
            cfg,
            processing_date=date(2025, 2, 28),
            source_file=tmp_path / "missing.csv",
        )

    with sqlite3.connect(cfg.local_sqlite_path) as conn:
        status, err = conn.execute(
            "SELECT status, error_message FROM pipeline_runs LIMIT 1"
        ).fetchone()
    assert status == "FAILED"
    assert "FileNotFoundError" in err
