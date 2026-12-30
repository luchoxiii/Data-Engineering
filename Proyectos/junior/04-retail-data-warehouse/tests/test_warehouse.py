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


def test_warehouse_preserves_latest_duplicate_monotonic_watermark_and_cloud_sql_dsn(tmp_path: Path) -> None:
    import pandas as pd
    from retail_dw.transform import prepare_customers, validate_sales_facts
    from retail_dw.warehouse import StarSchemaWarehouse

    # 1. Deduplicación debe conservar siempre el timestamp más reciente (aunque aparezca antes en el CSV)
    out_of_order = pd.DataFrame(
        [
            {
                "sale_id": "W-DUP",
                "sale_date": "2025-01-10",
                "product_id": "P-001",
                "customer_id": "C-001",
                "store_id": "S-01",
                "quantity": "5",
                "unit_price": "100.0",
                "discount_pct": "0",
                "updated_at": "2025-02-01T12:00:00Z",  # más reciente
            },
            {
                "sale_id": "W-DUP",
                "sale_date": "2025-01-10",
                "product_id": "P-001",
                "customer_id": "C-001",
                "store_id": "S-01",
                "quantity": "1",
                "unit_price": "100.0",
                "discount_pct": "0",
                "updated_at": "2025-01-10T12:00:00Z",  # más antiguo
            },
        ]
    )
    res = validate_sales_facts(out_of_order, {"P-001"}, {"C-001"}, {"S-01"}, {"P-001": 40.0})
    assert len(res.valid_df) == 1
    assert int(res.valid_df.iloc[0]["quantity"]) == 5

    # 2. prepare_customers descarta emails inválidos sin '@'
    cust_df = prepare_customers(
        pd.DataFrame(
            [
                {"customer_id": "C-1", "full_name": "Ok User", "email": "ok@example.com", "segment": "VIP", "city": "BA", "country": "AR"},
                {"customer_id": "C-2", "full_name": "Bad Mail", "email": "not-an-email", "segment": "VIP", "city": "BA", "country": "AR"},
            ]
        )
    )
    assert list(cust_df["customer_id"]) == ["C-1"]

    # 3. --full-refresh con lote anterior (enero) nunca retrocede el watermark de febrero
    cfg = _make_sqlite_config(tmp_path)
    jan = cfg.operational_data_dir / "sales_2025_01.csv"
    feb = cfg.operational_data_dir / "sales_2025_02.csv"
    run_warehouse_etl(cfg, sales_files=[jan, feb])
    wm_feb = StarSchemaWarehouse(cfg).get_watermark("fact_sales")
    run_warehouse_etl(cfg, sales_files=[jan], full_refresh=True)
    wm_after = StarSchemaWarehouse(cfg).get_watermark("fact_sales")
    assert wm_after == wm_feb

    # 4. GCP Cloud SQL Unix socket + sslrootcert DSN
    pg_unix = PostgresConfig("/cloudsql/p:r:i", 5432, "retail_dw", "dw_user", "pw", sslmode="require")
    assert "sslmode=disable" in pg_unix.dsn
    pg_tls = PostgresConfig("34.1.2.3", 5432, "retail_dw", "dw_user", "pw", sslmode="verify-ca", sslrootcert="/ca.pem")
    assert "sslrootcert=/ca.pem" in pg_tls.dsn


def test_watermark_loads_late_arriving_valid_sales_and_updates_without_rollback(tmp_path: Path) -> None:
    from retail_dw.warehouse import StarSchemaWarehouse

    cfg = _make_sqlite_config(tmp_path)
    jan = cfg.operational_data_dir / "sales_2025_01.csv"
    feb = cfg.operational_data_dir / "sales_2025_02.csv"

    # Carga inicial hasta febrero -> watermark en febrero (9 transacciones)
    r_init = run_warehouse_etl(cfg, sales_files=[jan, feb])
    assert r_init.kpis["transactions"] == 9
    wm_feb = StarSchemaWarehouse(cfg).get_watermark("fact_sales")

    # Re-ejecutar lo mismo sigue cargando 0 filas (idempotente)
    r_same = run_warehouse_etl(cfg, sales_files=[jan, feb])
    assert r_same.facts_loaded == 0

    # Lote tardío con una venta nueva de enero (updated_at < watermark de febrero)
    # y una corrección tardía de una venta existente (W-2025-0001) con timestamp
    # posterior al persistido (2025-01-05T10:15:00Z) pero menor al watermark de febrero
    late_csv = tmp_path / "sales_late_jan.csv"
    late_csv.write_text(
        "sale_id,sale_date,product_id,customer_id,store_id,quantity,unit_price,discount_pct,updated_at\n"
        "W-2025-LATE-01,2025-01-12,P-001,C-001,S-01,2,100.00,0,2025-01-12T18:00:00Z\n"
        "W-2025-0001,2025-01-05,P-001,C-001,S-01,3,99.90,10,2025-01-20T09:00:00Z\n",
        encoding="utf-8",
    )
    r_late = run_warehouse_etl(cfg, sales_files=[late_csv])
    assert r_late.facts_loaded == 2
    assert r_late.kpis["transactions"] == 10
    assert r_late.kpis["net_revenue"] > r_init.kpis["net_revenue"]
    # El watermark nunca retrocede a enero
    assert StarSchemaWarehouse(cfg).get_watermark("fact_sales") == wm_feb

    # Re-ejecutar el lote tardío no duplica ni recarga (0 hechos)
    r_late_repeat = run_warehouse_etl(cfg, sales_files=[late_csv])
    assert r_late_repeat.facts_loaded == 0
    assert r_late_repeat.kpis["transactions"] == 10


def test_subsecond_timestamp_precision_preserved_for_dedup_and_incremental_updates(
    tmp_path: Path,
) -> None:
    from retail_dw.warehouse import StarSchemaWarehouse

    cfg = _make_sqlite_config(tmp_path)
    batch1 = tmp_path / "sales_subsec_1.csv"
    batch1.write_text(
        "sale_id,sale_date,product_id,customer_id,store_id,quantity,unit_price,discount_pct,updated_at\n"
        "W-SUB-1,2025-02-20,P-001,C-001,S-01,1,100.00,0,2025-02-20T10:00:00.120000Z\n"
        "W-SUB-1,2025-02-20,P-001,C-001,S-01,2,100.00,0,2025-02-20T10:00:00.650000Z\n",
        encoding="utf-8",
    )
    r1 = run_warehouse_etl(cfg, sales_files=[batch1])
    assert r1.facts_loaded == 1
    assert r1.kpis["total_units"] == 2
    wm1 = StarSchemaWarehouse(cfg).get_watermark("fact_sales")
    assert wm1 == "2025-02-20T10:00:00.650000Z"

    # Actualización 250ms después dentro del mismo segundo -> debe detectarse y aplicarse
    batch2 = tmp_path / "sales_subsec_2.csv"
    batch2.write_text(
        "sale_id,sale_date,product_id,customer_id,store_id,quantity,unit_price,discount_pct,updated_at\n"
        "W-SUB-1,2025-02-20,P-001,C-001,S-01,4,100.00,0,2025-02-20T10:00:00.900000Z\n",
        encoding="utf-8",
    )
    r2 = run_warehouse_etl(cfg, sales_files=[batch2])
    assert r2.facts_loaded == 1
    assert r2.kpis["total_units"] == 4
    assert StarSchemaWarehouse(cfg).get_watermark("fact_sales") == "2025-02-20T10:00:00.900000Z"


def test_unknown_product_cost_preserves_null_margin_vs_explicit_zero_cost(tmp_path: Path) -> None:
    import pandas as pd
    from retail_dw.transform import prepare_products, validate_sales_facts

    # 1. Prueba unitaria de transformación: costo desconocido (None) vs costo explícito 0.0
    sales_df = pd.DataFrame(
        [
            {
                "sale_id": "W-UNKNOWN-COST",
                "sale_date": "2025-03-01",
                "product_id": "P-UNK",
                "customer_id": "C-001",
                "store_id": "S-01",
                "quantity": "2",
                "unit_price": "10.0",
                "discount_pct": "0",
                "updated_at": "2025-03-01T10:00:00Z",
            },
            {
                "sale_id": "W-ZERO-COST",
                "sale_date": "2025-03-01",
                "product_id": "P-ZERO",
                "customer_id": "C-001",
                "store_id": "S-01",
                "quantity": "2",
                "unit_price": "10.0",
                "discount_pct": "0",
                "updated_at": "2025-03-01T10:01:00Z",
            },
        ]
    )
    res = validate_sales_facts(
        raw_df=sales_df,
        valid_product_ids={"P-UNK", "P-ZERO"},
        valid_customer_ids={"C-001"},
        valid_store_ids={"S-01"},
        product_costs={"P-UNK": None, "P-ZERO": 0.0},
    )
    assert res.quarantine_df.empty
    by_id = res.valid_df.set_index("sale_id")

    assert by_id.loc["W-UNKNOWN-COST", "unit_cost"] is None
    assert by_id.loc["W-UNKNOWN-COST", "cost_amount"] is None
    assert by_id.loc["W-UNKNOWN-COST", "margin_amount"] is None
    assert bool(by_id.loc["W-UNKNOWN-COST", "margin_complete"]) is False

    assert float(by_id.loc["W-ZERO-COST", "unit_cost"]) == 0.0
    assert float(by_id.loc["W-ZERO-COST", "cost_amount"]) == 0.0
    assert float(by_id.loc["W-ZERO-COST", "margin_amount"]) == 20.0
    assert bool(by_id.loc["W-ZERO-COST", "margin_complete"]) is True

    # 2. Prueba end-to-end en SQLite: dim_product con unit_cost vacío -> NULL en fact_sales y margin_complete=0
    op_dir = tmp_path / "operational"
    op_dir.mkdir(parents=True, exist_ok=True)
    (op_dir / "products.csv").write_text(
        "product_id,product_name,category,brand,unit_cost\n"
        "P-UNK,Promo Mystery,Accesorios,BrandX,\n"
        "P-ZERO,Digital Voucher,Digital,BrandX,0.00\n",
        encoding="utf-8",
    )
    (op_dir / "customers.csv").write_text(
        "customer_id,full_name,email,segment,city,country\n"
        "C-001,Ada Lovelace,ada@example.com,VIP,London,UK\n",
        encoding="utf-8",
    )
    (op_dir / "stores.csv").write_text(
        "store_id,store_name,region,city,store_type\n"
        "S-01,Central Store,North,London,Flagship\n",
        encoding="utf-8",
    )
    sales_file = op_dir / "sales_2025_03.csv"
    sales_file.write_text(
        "sale_id,sale_date,product_id,customer_id,store_id,quantity,unit_price,discount_pct,updated_at\n"
        "W-UNKNOWN-COST,2025-03-01,P-UNK,C-001,S-01,2,10.0,0,2025-03-01T10:00:00Z\n"
        "W-ZERO-COST,2025-03-01,P-ZERO,C-001,S-01,2,10.0,0,2025-03-01T10:01:00Z\n",
        encoding="utf-8",
    )

    prep_df = prepare_products(pd.read_csv(op_dir / "products.csv", dtype=str))
    assert prep_df.set_index("product_id").loc["P-UNK", "unit_cost"] is None
    assert float(prep_df.set_index("product_id").loc["P-ZERO", "unit_cost"]) == 0.0

    cfg = WarehouseConfig(
        db_backend="sqlite",
        postgres=PostgresConfig("localhost", 5432, "retail_dw", "dw_user", ""),
        sqlite_db_path=tmp_path / "dw_cost.db",
        operational_data_dir=op_dir,
        quarantine_dir=tmp_path / "quarantine",
        sql_dir=PROJECT_ROOT / "sql",
    )
    summary = run_warehouse_etl(cfg, sales_files=[sales_file])
    assert summary.facts_loaded == 2
    assert summary.kpis["net_revenue"] == 40.0
    # Solo el producto con costo explícito 0.0 aporta 20.0 al margen total; el de costo desconocido NO fabrica +20.0
    assert summary.kpis["total_margin"] == 20.0

    with sqlite3.connect(cfg.sqlite_db_path) as conn:
        rows = {
            r[0]: r[1:]
            for r in conn.execute(
                "SELECT sale_id, unit_cost, cost_amount, margin_amount, margin_complete FROM vw_sales_bi"
            ).fetchall()
        }
    assert rows["W-UNKNOWN-COST"] == (None, None, None, 0)
    assert rows["W-ZERO-COST"] == (0.0, 0.0, 20.0, 1)
