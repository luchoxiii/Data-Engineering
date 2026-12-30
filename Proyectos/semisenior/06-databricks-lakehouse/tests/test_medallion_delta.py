"""Pruebas end-to-end del Lakehouse Medallion con Delta Lake real (ACID MERGE, Time Travel y Optimize)."""

from __future__ import annotations

from pathlib import Path

from deltalake import DeltaTable

from lakehouse.config import LakehouseConfig, UnityCatalogConfig
from lakehouse.gold import get_silver_history, read_silver_time_travel
from lakehouse.pipeline import run_medallion_pipeline

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_config(tmp_path: Path) -> LakehouseConfig:
    return LakehouseConfig(
        unity_catalog=UnityCatalogConfig(),
        landing_data_dir=PROJECT_ROOT / "data" / "landing",
        lakehouse_root_dir=tmp_path / "delta_lakehouse",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
    )


def test_medallion_acid_merge_time_travel_idempotency_and_optimize(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    b1 = cfg.landing_data_dir / "retail_orders_batch_1.csv"
    b2 = cfg.landing_data_dir / "retail_orders_batch_2.csv"

    # Lote 1: 8 filas -> 2 cuarentena (fecha-mala, qty=-2), 1 dup (LK-0004) -> 5 válidas en Silver (4 COMPLETED + 1 CANCELLED)
    r1 = run_medallion_pipeline(cfg, batch_files=[b1], run_optimize=False)
    assert r1.bronze_rows_appended == 8
    assert r1.silver_rows_valid == 5
    assert r1.silver_rows_quarantined == 2
    assert r1.silver_duplicates_removed == 1
    assert r1.silver_version == 0
    assert (cfg.lakehouse_root_dir / "silver" / "orders" / "_delta_log").exists()

    # Lote 2: 5 filas -> 1 cuarentena (LK-0011 sin customer_id), 1 UPDATE (LK-0002 qty 1->2), 3 INSERT -> 8 filas totales en Silver
    r2 = run_medallion_pipeline(cfg, batch_files=[b2], run_optimize=True)
    assert r2.silver_rows_valid == 4
    assert r2.silver_rows_quarantined == 1
    assert r2.silver_version == 1
    assert r2.optimization is not None
    assert r2.optimization["files_after"] <= r2.optimization["files_before"]

    # Verifica Time Travel: versión 0 conserva qty=1 para LK-2025-0002; versión 1 refleja qty=2 tras ACID MERGE
    v0_df = read_silver_time_travel(cfg, version=0)
    v1_df = read_silver_time_travel(cfg, version=1)
    assert len(v0_df) == 5
    assert len(v1_df) == 8
    assert int(v0_df.loc[v0_df["order_id"] == "LK-2025-0002", "quantity"].iloc[0]) == 1
    assert int(v1_df.loc[v1_df["order_id"] == "LK-2025-0002", "quantity"].iloc[0]) == 2
    assert float(v1_df.loc[v1_df["order_id"] == "LK-2025-0002", "net_amount"].iloc[0]) == 456.0

    # Verifica ausencia de PII en claro en Silver
    assert "customer_email" not in v1_df.columns
    assert all(len(h) == 64 and "@" not in h for h in v1_df["customer_email_hash"])

    # Verifica idempotencia: re-procesar lote 2 mantiene exactamente 8 filas en Silver
    r3 = run_medallion_pipeline(cfg, batch_files=[b2], run_optimize=False)
    latest_silver = DeltaTable(str(cfg.lakehouse_root_dir / "silver" / "orders")).to_pandas(engine="datafusion")
    assert len(latest_silver) == 8
    assert r3.gold_completed_revenue == r2.gold_completed_revenue

    # Verifica historial transaccional ACID (_delta_log)
    history = get_silver_history(cfg)
    assert len(history) >= 3


def test_medallion_handles_all_invalid_first_batch_and_all_cancelled_gold(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    all_bad = tmp_path / "all_bad.csv"
    all_bad.write_text(
        "order_id,order_date,customer_id,customer_email,product_id,category,channel,region,quantity,unit_price,discount_pct,status\n"
        "LK-INF,2025-01-01,C-1,a@b.com,SKU-1,home,web,AMBA,1,inf,0,COMPLETED\n",
        encoding="utf-8",
    )
    r_bad = run_medallion_pipeline(cfg, batch_files=[all_bad], run_optimize=False)
    assert r_bad.silver_rows_valid == 0
    assert r_bad.silver_rows_quarantined == 1
    assert r_bad.gold_daily_rows == 0
    assert r_bad.gold_completed_revenue == 0.0

    only_cancelled = tmp_path / "cancelled.csv"
    only_cancelled.write_text(
        "order_id,order_date,customer_id,customer_email,product_id,category,channel,region,quantity,unit_price,discount_pct,status\n"
        "LK-CAN,2025-01-02,C-1,a@b.com,SKU-1,home,web,AMBA,1,50.0,0,CANCELLED\n",
        encoding="utf-8",
    )
    r_can = run_medallion_pipeline(cfg, batch_files=[only_cancelled], run_optimize=False)
    assert r_can.silver_rows_valid == 1
    assert r_can.gold_daily_rows == 0
    assert r_can.gold_category_rows == 0
    assert r_can.gold_completed_revenue == 0.0


def test_silver_merge_does_not_overwrite_newer_order_with_stale_event(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    newer_csv = tmp_path / "newer.csv"
    newer_csv.write_text(
        "order_id,order_date,customer_id,customer_email,product_id,category,channel,region,quantity,unit_price,discount_pct,status\n"
        "LK-STALE-1,2025-02-15,C-1,a@b.com,SKU-1,home,web,AMBA,5,100.00,0,COMPLETED\n",
        encoding="utf-8",
    )
    run_medallion_pipeline(cfg, batch_files=[newer_csv], run_optimize=False)

    # Llega tarde una versión más antigua (order_date anterior) para el mismo order_id -> NO debe sobrescribir
    older_csv = tmp_path / "older.csv"
    older_csv.write_text(
        "order_id,order_date,customer_id,customer_email,product_id,category,channel,region,quantity,unit_price,discount_pct,status\n"
        "LK-STALE-1,2025-02-01,C-1,a@b.com,SKU-1,home,web,AMBA,1,100.00,0,CANCELLED\n",
        encoding="utf-8",
    )
    run_medallion_pipeline(cfg, batch_files=[older_csv], run_optimize=False)

    silver_df = DeltaTable(str(cfg.lakehouse_root_dir / "silver" / "orders")).to_pandas(engine="datafusion")
    row = silver_df.loc[silver_df["order_id"] == "LK-STALE-1"].iloc[0]
    assert int(row["quantity"]) == 5
    assert str(row["status"]) == "COMPLETED"
    assert str(row["order_date"]) == "2025-02-15"


def test_databricks_notebooks_handle_file_fingerprint_null_status_and_deterministic_dedup() -> None:
    nb1 = (PROJECT_ROOT / "notebooks" / "01_bronze_ingestion.py").read_text(encoding="utf-8")
    nb2 = (PROJECT_ROOT / "notebooks" / "02_silver_cleaning.py").read_text(encoding="utf-8")

    assert "_file_fingerprint" in nb1
    assert 'on=["_source_file", "_file_fingerprint"]' in nb1
    assert 'F.col("status_clean").isNull() | ~F.col("status_clean").isin("COMPLETED", "CANCELLED")' in nb2
    assert 'F.col("_source_file").desc()' in nb2
    assert "s.order_date > t.order_date" in nb2


def test_bronze_idempotency_and_silver_business_version_precedence(tmp_path: Path) -> None:
    """Re-ingestar v1 (t=10:00) tras v2 (t=12:00) no duplica Bronze ni sobrescribe v2 en Silver."""
    cfg = _make_config(tmp_path)
    header = (
        "order_id,order_date,customer_id,customer_email,product_id,category,channel,"
        "region,quantity,unit_price,discount_pct,status,event_ts,source_version\n"
    )

    v1_csv = tmp_path / "orders_v1.csv"
    v1_csv.write_text(
        header
        + "LK-VER-001,2025-02-10,C-10,alice@example.com,SKU-1,home,web,AMBA,1,100.00,0,COMPLETED,2025-02-10T10:00:00Z,1\n",
        encoding="utf-8",
    )
    v2_csv = tmp_path / "orders_v2.csv"
    v2_csv.write_text(
        header
        + "LK-VER-001,2025-02-10,C-10,alice@example.com,SKU-1,home,web,AMBA,4,125.00,0,COMPLETED,2025-02-10T12:00:00Z,2\n",
        encoding="utf-8",
    )

    r1 = run_medallion_pipeline(cfg, batch_files=[v1_csv], run_optimize=False)
    assert r1.bronze_rows_appended == 1
    r2 = run_medallion_pipeline(cfg, batch_files=[v2_csv], run_optimize=False)
    assert r2.bronze_rows_appended == 1

    bronze_path = str(cfg.lakehouse_root_dir / "bronze" / "orders_raw")
    silver_path = str(cfg.lakehouse_root_dir / "silver" / "orders")
    assert len(DeltaTable(bronze_path).to_pandas(engine="datafusion")) == 2

    # Re-ingesta idéntica de v1 con _ingested_at posterior -> Bronze omite duplicado (0 filas) y Silver conserva v2
    r3_repeat = run_medallion_pipeline(cfg, batch_files=[v1_csv], run_optimize=False)
    assert r3_repeat.bronze_rows_appended == 0
    assert len(DeltaTable(bronze_path).to_pandas(engine="datafusion")) == 2

    # Incluso si v1 reingresa en un archivo nuevo (nombre léxico mayor + _ingested_at más nuevo),
    # Silver ordena estrictamente por versión de negocio (event_ts / source_version) y retiene v2 (t=12:00).
    z_replay_v1 = tmp_path / "zzz_late_replay_v1.csv"
    z_replay_v1.write_text(
        header
        + "LK-VER-001,2025-02-10,C-10,alice@example.com,SKU-1,home,web,AMBA,1,100.00,0,CANCELLED,2025-02-10T10:00:00Z,1\n"
        + "LK-VER-002,2025-02-10,C-11,bob@example.com,SKU-2,sports,web,AMBA,2,50.00,0,COMPLETED,2025-02-10T11:00:00Z,1\n",
        encoding="utf-8",
    )
    r4_replay = run_medallion_pipeline(cfg, batch_files=[z_replay_v1], run_optimize=False)
    assert r4_replay.bronze_rows_appended == 2

    silver_df = DeltaTable(silver_path).to_pandas(engine="datafusion")
    v1_row = silver_df.loc[silver_df["order_id"] == "LK-VER-001"].iloc[0]
    assert int(v1_row["quantity"]) == 4
    assert float(v1_row["net_amount"]) == 500.0
    assert str(v1_row["status"]) == "COMPLETED"
    assert str(v1_row["_business_ts"]) == "2025-02-10T12:00:00.000000Z"
    assert int(v1_row["_source_version"]) == 2

    # Desempate por source_version ante igual event_ts: v1 (source_version=1) reingestado no vence a source_version=2
    same_ts_v2 = tmp_path / "same_ts_v2.csv"
    same_ts_v2.write_text(
        header
        + "LK-VER-002,2025-02-10,C-11,bob@example.com,SKU-2,sports,web,AMBA,7,50.00,0,COMPLETED,2025-02-10T11:00:00Z,2\n",
        encoding="utf-8",
    )
    run_medallion_pipeline(cfg, batch_files=[same_ts_v2], run_optimize=False)
    same_ts_v1_late = tmp_path / "zzz_same_ts_v1_late.csv"
    same_ts_v1_late.write_text(
        header
        + "LK-VER-002,2025-02-10,C-11,bob@example.com,SKU-2,sports,web,AMBA,2,50.00,0,CANCELLED,2025-02-10T11:00:00Z,1\n",
        encoding="utf-8",
    )
    run_medallion_pipeline(cfg, batch_files=[same_ts_v1_late], run_optimize=False)
    silver_final = DeltaTable(silver_path).to_pandas(engine="datafusion")
    row2 = silver_final.loc[silver_final["order_id"] == "LK-VER-002"].iloc[0]
    assert int(row2["quantity"]) == 7
    assert int(row2["_source_version"]) == 2
    assert str(row2["status"]) == "COMPLETED"
