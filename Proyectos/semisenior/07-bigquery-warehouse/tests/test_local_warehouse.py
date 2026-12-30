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


def test_timezone_chronological_comparison_and_late_arriving_orders(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    # +05:00 -> 2025-01-10T07:00:00Z (más antiguo) vs 2025-01-10T09:00:00Z (más reciente),
    # aunque lexicográficamente "12:00:00+05:00" > "09:00:00Z".
    tz_csv = tmp_path / "orders_tz.csv"
    tz_csv.write_text(
        "order_id,order_date,customer_id,product_id,channel,status,quantity,unit_price,discount_pct,updated_at\n"
        "BQ-TZ-1,2025-01-10,CUST-001,PROD-101,web,completed,5,100.00,0,2025-01-10T09:00:00Z\n"
        "BQ-TZ-1,2025-01-10,CUST-001,PROD-101,web,cancelled,1,100.00,0,2025-01-10T12:00:00+05:00\n",
        encoding="utf-8",
    )
    s1 = run_local_warehouse(cfg, batch_files=[tz_csv])
    assert s1.orders_upserted == 1
    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        row = conn.execute(
            "SELECT status, quantity, updated_at FROM fct_orders WHERE order_id = 'BQ-TZ-1'"
        ).fetchone()
    assert row[:2] == ("completed", 5)

    # Pedido tardío válido con timestamp <= watermark (en zona -03:00 -> 08:00 UTC) debe incorporarse sin retroceder watermark
    late_csv = tmp_path / "orders_late.csv"
    late_csv.write_text(
        "order_id,order_date,customer_id,product_id,channel,status,quantity,unit_price,discount_pct,updated_at\n"
        "BQ-LATE-1,2025-01-09,CUST-002,PROD-102,mobile,completed,2,50.00,0,2025-01-10T05:00:00-03:00\n",
        encoding="utf-8",
    )
    s2 = run_local_warehouse(cfg, batch_files=[late_csv])
    assert s2.orders_upserted == 1
    assert s2.watermark_after == s1.watermark_after


def test_exact_int64_parsing_preserves_precision_and_rejects_invalid(tmp_path: Path) -> None:
    """Enteros > 2**53 (9007199254740993) se preservan bit a bit sin pasar por float; inválidos se rechazan."""
    from decimal import Decimal
    import pyarrow.parquet as pq
    from bq_warehouse.local_engine import _parse_int64, _parse_positive_int

    exact_big = (2**53) + 1  # 9007199254740993 -> float() perdería precisión convirtiéndolo a 9007199254740992
    assert _parse_positive_int("9007199254740993") == exact_big
    assert _parse_positive_int(exact_big) == exact_big
    assert _parse_positive_int("9007199254740993.0") == exact_big
    assert _parse_positive_int(str((2**63) - 1)) == (2**63) - 1
    assert _parse_int64(str(-(2**63))) == -(2**63)

    for bad in (
        2**63,
        str(2**63),
        -(2**63) - 1,
        "1e20",
        1e20,
        "1e10000000",
        "1.9",
        1.9,
        Decimal("1.9"),
        True,
        False,
        "True",
        "0",
        "-5",
        "nan",
        "inf",
        float("inf"),
        "1_000",
    ):
        assert _parse_positive_int(bad) is None, f"Debió rechazar {bad!r}"

    cfg = _make_cfg(tmp_path)
    edge_csv = tmp_path / "orders_int64.csv"
    edge_csv.write_text(
        "order_id,order_date,customer_id,product_id,channel,status,quantity,unit_price,discount_pct,updated_at\n"
        "BQ-INT64-OK,2025-01-15,CUST-001,PROD-101,web,completed,9007199254740993,1.00,0,2025-01-15T10:00:00Z\n"
        f"BQ-INT64-OVF,2025-01-15,CUST-001,PROD-101,web,completed,{2**63},1.00,0,2025-01-15T10:00:00Z\n"
        "BQ-INT64-SCI,2025-01-15,CUST-001,PROD-101,web,completed,1e20,1.00,0,2025-01-15T10:00:00Z\n"
        "BQ-INT64-FRAC,2025-01-15,CUST-001,PROD-101,web,completed,1.9,1.00,0,2025-01-15T10:00:00Z\n"
        "BQ-INT64-BOOL,2025-01-15,CUST-001,PROD-101,web,completed,True,1.00,0,2025-01-15T10:00:00Z\n",
        encoding="utf-8",
    )
    summary = run_local_warehouse(cfg, batch_files=[edge_csv])
    assert summary.orders_valid == 1
    assert summary.orders_quarantined == 4

    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        stored_qty = conn.execute(
            "SELECT quantity FROM fct_orders WHERE order_id = 'BQ-INT64-OK'"
        ).fetchone()[0]
    assert stored_qty == 9007199254740993

    pq_file = cfg.parquet_marts_dir / "fct_orders" / "order_year=2025" / "order_month=01" / "part-00000.parquet"
    assert pq.read_table(pq_file).to_pydict()["quantity"] == [9007199254740993]
