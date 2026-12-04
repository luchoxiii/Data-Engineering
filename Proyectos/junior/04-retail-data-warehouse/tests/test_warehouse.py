"""Pruebas funcionales del esquema estrella, integridad referencial y cargas incrementales."""

from __future__ import annotations

import sqlite3
from pathlib import Path

from retail_dw.config import PostgresConfig, WarehouseConfig
from retail_dw.pipeline import run_warehouse_etl

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_sqlite_config(tmp_path: Path) -> WarehouseConfig:
    return WarehouseConfig(
        db_backend="sqlite",
        postgres=PostgresConfig("localhost", 5432, "retail_dw", "dw_user", ""),
        sqlite_db_path=tmp_path / "dw.db",
        operational_data_dir=PROJECT_ROOT / "data" / "operational",
        quarantine_dir=tmp_path / "quarantine",
        sql_dir=PROJECT_ROOT / "sql",
    )


def test_incremental_star_schema_load_and_watermark(tmp_path: Path) -> None:
    cfg = _make_sqlite_config(tmp_path)
    jan_file = cfg.operational_data_dir / "sales_2025_01.csv"
    feb_file = cfg.operational_data_dir / "sales_2025_02.csv"

    # Lote 1 (enero): 7 filas -> 5 válidas, 2 cuarentena (P-999 huérfano y qty=-1)
    run1 = run_warehouse_etl(cfg, sales_files=[jan_file])
    assert run1.sales_read == 7
    assert run1.sales_valid == 5
    assert run1.sales_quarantined == 2
    assert run1.facts_loaded == 5
    assert run1.kpis["transactions"] == 5

    # Re-ejecutar lote 1: el watermark evita recargar filas ya procesadas
    run1_repeat = run_warehouse_etl(cfg, sales_files=[jan_file])
    assert run1_repeat.facts_loaded == 0
    assert run1_repeat.kpis["transactions"] == 5

    # Lote 2 (febrero): suma 4 nuevas filas incrementales -> 9 totales en 2 meses
    run2 = run_warehouse_etl(cfg, sales_files=[jan_file, feb_file])
    assert run2.facts_loaded == 4
    assert run2.kpis["transactions"] == 9
    assert len(run2.kpis["monthly_trend"]) == 2
    assert run2.kpis["net_revenue"] > 0
    assert run2.kpis["avg_ticket"] > 0
    assert run2.kpis["total_margin"] > 0

    # Verifica claves sustitutas y emails hasheados (sin PII en claro)
    with sqlite3.connect(cfg.sqlite_db_path) as conn:
        dim_prod_count = conn.execute("SELECT COUNT(*) FROM dim_product").fetchone()[0]
        dim_cust_count = conn.execute("SELECT COUNT(*) FROM dim_customer").fetchone()[0]
        dim_store_count = conn.execute("SELECT COUNT(*) FROM dim_store").fetchone()[0]
        sample_email_hash = conn.execute("SELECT email_hash FROM dim_customer LIMIT 1").fetchone()[0]

    assert dim_prod_count == 6
    assert dim_cust_count == 5
    assert dim_store_count == 4
    assert "@" not in sample_email_hash
    assert len(sample_email_hash) == 64

    with sqlite3.connect(cfg.sqlite_db_path) as conn:
        months = {r[0] for r in conn.execute("SELECT month_name FROM dim_date").fetchall()}
    assert months == {"January", "February"}


def test_warehouse_transform_rejects_missing_columns_and_infinity() -> None:
    import pandas as pd
    import pytest
    from retail_dw.transform import prepare_products, validate_sales_facts

    with pytest.raises(ValueError, match="Columnas obligatorias faltantes"):
        prepare_products(pd.DataFrame([{"product_id": "P-1"}]))

    bad_sales = pd.DataFrame(
        [
            {
                "sale_id": "W-INF",
                "sale_date": "2025-01-05",
                "product_id": "P-001",
                "customer_id": "C-001",
                "store_id": "S-01",
                "quantity": "1",
                "unit_price": "inf",
                "discount_pct": "0",
                "updated_at": "2025-01-05T10:00:00Z",
            }
        ]
    )
    res = validate_sales_facts(bad_sales, {"P-001"}, {"C-001"}, {"S-01"}, {"P-001": 10.0})
    assert res.valid_df.empty
    assert "invalid_unit_price" in res.quarantine_df.iloc[0]["rejection_reason"]
