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


def test_azure_execution_mode_refuses_silent_local_fallback(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    azure_cfg = ADFPipelineConfig(
        execution_mode="azure",
        azure=cfg.azure,
        adf_dir=cfg.adf_dir,
        source_data_dir=cfg.source_data_dir,
        local_adls_dir=cfg.local_adls_dir,
        local_sqlite_path=cfg.local_sqlite_path,
        quarantine_dir=cfg.quarantine_dir,
    )
    with pytest.raises(RuntimeError, match="Azure Data Factory Studio"):
        run_local_adf_pipeline(azure_cfg, processing_date=date(2025, 2, 28))


def test_adf_transform_rejects_infinity_price(tmp_path: Path) -> None:
    from adf_integration.transform import transform_sales_csv

    inf_csv = tmp_path / "inf.csv"
    inf_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        "ADF-INF,2025-02-28,Norte,ST-1,SKU-1,1,inf\n",
        encoding="utf-8",
    )
    res = transform_sales_csv(inf_csv, date(2025, 2, 28), "raw/sales/inf.csv")
    assert res.valid_df.empty
    assert "invalid_unit_price" in res.quarantine_df.iloc[0]["rejection_reason"]


def test_adf_transform_quarantines_decimal14_2_overflow(tmp_path: Path) -> None:
    from adf_integration.transform import transform_sales_csv

    ovf_csv = tmp_path / "overflow.csv"
    ovf_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        "ADF-OVF,2025-02-28,Norte,ST-1,SKU-1,2000000,999999.99\n"
        "ADF-OK,2025-02-28,Norte,ST-1,SKU-1,2,50.00\n",
        encoding="utf-8",
    )
    res = transform_sales_csv(ovf_csv, date(2025, 2, 28), "raw/sales/overflow.csv")
    assert len(res.valid_df) == 1
    assert res.valid_df.iloc[0]["sale_id"] == "ADF-OK"
    assert len(res.quarantine_df) == 1
    assert res.quarantine_df.iloc[0]["sale_id"] == "ADF-OVF"
    assert "total_amount_overflow" in res.quarantine_df.iloc[0]["rejection_reason"]


def test_historical_load_never_overwrites_newer_sale_version(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    newer_csv = tmp_path / "sales_2025_03_10.csv"
    newer_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        "ADF-HIST-1,2025-03-10,Norte,ST-001,SKU-100,2,100.00\n",
        encoding="utf-8",
    )
    older_csv = tmp_path / "sales_2025_03_01.csv"
    older_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        "ADF-HIST-1,2025-03-01,Norte,ST-001,SKU-100,1,100.00\n",
        encoding="utf-8",
    )
    latest_csv = tmp_path / "sales_2025_03_15.csv"
    latest_csv.write_text(
        "sale_id,sale_date,region,store_code,product_sku,quantity,unit_price\n"
        "ADF-HIST-1,2025-03-15,Norte,ST-001,SKU-100,3,100.00\n",
        encoding="utf-8",
    )

    # 1. Cargar versión reciente (2025-03-10, total 200.00)
    run_newer = run_local_adf_pipeline(cfg, processing_date=date(2025, 3, 10), source_file=newer_csv)
    assert run_newer.status == "SUCCEEDED"
    assert run_newer.rows_loaded == 1

    # 2. Reprocesar carga histórica anterior (2025-03-01, total 100.00) -> NO debe sobrescribir
    run_older = run_local_adf_pipeline(cfg, processing_date=date(2025, 3, 1), source_file=older_csv)
    assert run_older.status == "SUCCEEDED"
    assert run_older.rows_loaded == 0

    with sqlite3.connect(cfg.local_sqlite_path) as conn:
        sale_date_db, proc_date_db, total_db = conn.execute(
            "SELECT sale_date, processing_date, total_amount FROM sales_curated WHERE sale_id = 'ADF-HIST-1'"
        ).fetchone()
    assert sale_date_db == "2025-03-10"
    assert proc_date_db == "2025-03-10"
    assert float(total_db) == 200.0

    # 3. Una actualización posterior (2025-03-15, total 300.00) SÍ actualiza
    run_latest = run_local_adf_pipeline(cfg, processing_date=date(2025, 3, 15), source_file=latest_csv)
    assert run_latest.status == "SUCCEEDED"
    assert run_latest.rows_loaded == 1

    with sqlite3.connect(cfg.local_sqlite_path) as conn:
        sale_date_db, proc_date_db, total_db = conn.execute(
            "SELECT sale_date, processing_date, total_amount FROM sales_curated WHERE sale_id = 'ADF-HIST-1'"
        ).fetchone()
    assert sale_date_db == "2025-03-15"
    assert proc_date_db == "2025-03-15"
    assert float(total_db) == 300.0
