"""Pruebas funcionales end-to-end del motor analítico local (incremental MERGE, watermark, Parquet y reconciliación)."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from bq_warehouse.config import BigQueryConfig, WarehouseConfig
from bq_warehouse.local_engine import fetch_looker_kpis, run_local_warehouse
from bq_warehouse.pipeline import main

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, execution_mode: str = "local") -> WarehouseConfig:
    return WarehouseConfig(
        execution_mode=execution_mode,
        bigquery=BigQueryConfig(),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        warehouse_db_path=tmp_path / "warehouse" / "bq.db",
        parquet_marts_dir=tmp_path / "marts_parquet",
        quarantine_dir=tmp_path / "quarantine",
        dbt_project_dir=PROJECT_ROOT / "dbt",
        project_root=PROJECT_ROOT,
    )


def test_incremental_watermark_merge_idempotency_and_reconciliation(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    b1 = PROJECT_ROOT / "data" / "source" / "orders_batch_1.csv"
    b2 = PROJECT_ROOT / "data" / "source" / "orders_batch_2.csv"

    # Lote 1: 8 filas (1 duplicado BQ-2025-0003, 2 inválidas BAD1/BAD2 -> 5 válidas en fct_orders)
    s1 = run_local_warehouse(cfg, batch_files=[b1])
    assert s1.orders_read == 8
    assert s1.orders_valid == 5
    assert s1.orders_duplicates_removed == 1
    assert s1.orders_quarantined == 2
    assert s1.orders_upserted == 5
    assert s1.reconciliation_ok is True
    assert s1.parquet_files_written == 1  # Solo enero 2025

    # Re-ejecución idempotente del lote 1: 0 filas nuevas por watermark
    s1_repeat = run_local_warehouse(cfg, batch_files=[b1])
    assert s1_repeat.orders_upserted == 0
    assert s1_repeat.completed_revenue == s1.completed_revenue

    # Lote 2: actualiza BQ-2025-0002 (pending -> completed, qty 1 -> 2) + 3 nuevos + 1 inválido (BAD3)
    s2 = run_local_warehouse(cfg, batch_files=[b2])
    assert s2.orders_read == 5
    assert s2.orders_valid == 4
    assert s2.orders_quarantined == 1
    assert s2.orders_upserted == 4
    assert s2.reconciliation_ok is True
    assert s2.parquet_files_written == 2  # Enero + Febrero 2025
    assert s2.completed_revenue > s1.completed_revenue

    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        total_facts = conn.execute("SELECT COUNT(1) FROM fct_orders").fetchone()[0]
        bq02 = conn.execute(
            "SELECT status, quantity, net_amount, customer_sk FROM fct_orders WHERE order_id = 'BQ-2025-0002'"
        ).fetchone()
        cancelled_day = conn.execute(
            "SELECT daily_kpi_sk, margin_pct, avg_order_value FROM mart_daily_kpis WHERE order_date = '2025-01-25'"
        ).fetchone()
        accounting_breaks = conn.execute(
            "SELECT COUNT(1) FROM fct_orders WHERE ABS((gross_amount - discount_amount) - net_amount) > 0.01"
        ).fetchone()[0]
    assert total_facts == 8
    assert bq02[:3] == ("completed", 2, 342.0)
    # Verifica paridad exacta SHA-256 con dbt/macros/surrogate_key.sql (case-preserving "CUST-002")
    import hashlib
    assert bq02[3] == hashlib.sha256(b"CUST-002").hexdigest()
    assert cancelled_day is not None and len(cancelled_day[0]) == 64
    assert cancelled_day[1] == 0.0 and cancelled_day[2] == 0.0
    assert accounting_breaks == 0

    kpis = fetch_looker_kpis(cfg.warehouse_db_path)
    assert len(kpis["by_channel"]) == 3
    assert len(kpis["top_customers"]) >= 4


def test_bigquery_mode_refuses_silent_sqlite_fallback(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, execution_mode="bigquery")
    with pytest.raises(RuntimeError, match="dbt run"):
        run_local_warehouse(cfg)


def test_cli_returns_clean_exit_codes() -> None:
    assert main(["--validate-dbt"]) == 0
    assert main(["--batch-file", "does_not_exist_12345.csv"]) == 1
