"""Pruebas end-to-end del generador multi-formato, skew/salting, comparativa y Parquet Hive."""

from __future__ import annotations

from pathlib import Path

import pyarrow.parquet as pq
import pytest

from spark_processing.config import CloudSparkConfig, SparkPipelineConfig
from spark_processing.local_engine import run_local_benchmark
from spark_processing.pipeline import main

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, rows: int = 3_000, engine: str = "local") -> SparkPipelineConfig:
    return SparkPipelineConfig(
        execution_engine=engine,
        dataset_rows=rows,
        dataset_seed=42,
        skew_hot_ratio=0.45,
        num_partitions=8,
        salt_buckets=8,
        input_data_dir=tmp_path / "generated",
        output_parquet_dir=tmp_path / "output_parquet",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
        cloud=CloudSparkConfig(),
    )


def test_distributed_benchmark_skew_salting_equivalence_and_hive_parquet(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, rows=3_000)
    report = run_local_benchmark(cfg)

    assert report.input_orders_rows == 3_003  # 3000 + 2 invalid + 1 duplicate
    assert report.valid_orders_rows == 3_000
    assert report.quarantined_rows == 2
    assert report.duplicates_removed == 1
    assert report.equivalence_ok is True
    assert report.speedup_factor > 1.0
    assert report.optimized.duration_ms < report.unoptimized.duration_ms

    # Skew antes del salting debe ser alto y reducirse drásticamente tras salting
    assert report.skew_report.top_hot_keys[0]["key"] == "CUST-HOT-0001"
    assert report.skew_report.before_salting.skew_ratio > 3.0
    assert report.skew_report.after_salting.skew_ratio < 1.5
    assert report.skew_report.skew_reduction_factor > 2.0

    # Parquet Hive particionado sin columnas de partición duplicadas en el payload
    parquet_files = sorted((tmp_path / "output_parquet").rglob("*.parquet"))
    assert len(parquet_files) == report.parquet_partitions_written
    assert len(parquet_files) >= 3  # Ene, Feb, Mar 2025
    schema_names = set(pq.read_schema(parquet_files[0]).names)
    assert "order_year" not in schema_names
    assert "order_month" not in schema_names
    assert "region_7d_rolling_revenue" in schema_names
    assert "category_product_rank" in schema_names

    # Cuarentena generada en CSV (sanitizada CWE-1236) y en Parquet columnar
    qfiles = list((tmp_path / "quarantine").glob("spark_quarantine_*.csv"))
    assert len(qfiles) == 1
    qtext = qfiles[0].read_text(encoding="utf-8")
    assert "'=CMD|" in qtext
    q_pq = list((tmp_path / "quarantine").glob("spark_quarantine_*.parquet"))
    assert len(q_pq) == 1
    assert pq.read_table(q_pq[0]).num_rows == 2

    # Verificación de readback Parquet + orders.parquet generado + customer_id_sha256
    assert (tmp_path / "generated" / "orders.parquet").exists()
    assert report.parquet_summary is not None
    assert report.parquet_summary.verified_readback_ok is True
    assert report.parquet_summary.codec == "snappy"
    assert "customer_id_sha256" in schema_names
    assert "customer_id" not in schema_names


def test_fast_mode_zstd_parquet_and_stale_partition_cleanup(tmp_path: Path) -> None:
    stale = tmp_path / "output_parquet" / "orders_analytics" / "order_year=1999" / "order_month=01"
    stale.mkdir(parents=True)
    (stale / "stale.parquet").write_bytes(b"stale")

    cfg = SparkPipelineConfig(
        execution_engine="local",
        dataset_rows=2_000,
        dataset_seed=7,
        skew_hot_ratio=0.50,
        num_partitions=8,
        salt_buckets=8,
        input_data_dir=tmp_path / "generated",
        output_parquet_dir=tmp_path / "output_parquet",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
        cloud=CloudSparkConfig(),
        parquet_codec="zstd",
        skip_unoptimized=True,
    )
    report = run_local_benchmark(cfg)
    assert report.equivalence_ok is True
    assert report.unoptimized.strategy_name == "skipped_fast_mode"
    assert report.parquet_summary is not None
    assert report.parquet_summary.codec == "zstd"
    assert report.parquet_summary.verified_readback_ok is True
    assert not (tmp_path / "output_parquet" / "orders_analytics" / "order_year=1999").exists()


def test_cli_validate_and_invalid_args_return_clean_exit_codes() -> None:
    assert main(["--validate-spark"]) == 0
    assert main(["--rows", "10"]) == 1  # Menor al mínimo permitido (100)


def test_spark_engine_fails_fast_without_pyspark_installed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import builtins

    real_import = builtins.__import__

    def _block_pyspark(name: str, *args: object, **kwargs: object) -> object:
        if name == "pyspark" or name.startswith("pyspark."):
            raise ImportError("pyspark simulated absent")
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _block_pyspark)
    from spark_processing.spark_job import run_pyspark_job

    with pytest.raises(RuntimeError, match="pyspark>=3.5"):
        run_pyspark_job(_make_cfg(tmp_path, rows=200, engine="spark"))


def test_rolling_7d_uses_calendar_days_and_parquet_write_preserves_previous_on_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import pandas as pd
    import pyarrow as pa
    from spark_processing.local_engine import (
        _compute_analytics_optimized,
        _compute_analytics_unoptimized,
    )
    from spark_processing.parquet_io import write_hive_partitioned_parquet

    prod_pq = tmp_path / "products.parquet"
    store_pq = tmp_path / "stores.parquet"
    pd.DataFrame(
        [{"product_id": "P-1", "product_name": "Item", "category": "tech", "unit_cost": 10.0, "list_price": 100.0}]
    ).to_parquet(prod_pq, index=False)
    pd.DataFrame(
        [{"store_id": "S-1", "store_name": "Main", "region": "LATAM", "tier": "A"}]
    ).to_parquet(store_pq, index=False)

    # Fechas con brecha > 7 días calendario: 2025-01-01 ($100) y 2025-01-20 ($50) -> rolling 7d el 2025-01-20 debe ser 50.0 (NO 150.0)
    orders_df = pd.DataFrame(
        [
            {
                "order_id": "O-1",
                "order_date": "2025-01-01",
                "customer_id": "C-1",
                "product_id": "P-1",
                "store_id": "S-1",
                "channel": "web",
                "status": "completed",
                "quantity": 1,
                "unit_price": 100.0,
                "discount_pct": 0.0,
            },
            {
                "order_id": "O-2",
                "order_date": "2025-01-20",
                "customer_id": "C-1",
                "product_id": "P-1",
                "store_id": "S-1",
                "channel": "web",
                "status": "completed",
                "quantity": 1,
                "unit_price": 50.0,
                "discount_pct": 0.0,
            },
        ]
    )
    events_df = pd.DataFrame(columns=["order_id", "event_type", "latency_ms", "device"])
    opt_df, _ = _compute_analytics_optimized(orders_df, events_df, prod_pq, store_pq)
    unopt_df, _ = _compute_analytics_unoptimized(orders_df, events_df, prod_pq, store_pq)
    assert float(opt_df.loc[opt_df["order_id"] == "O-2", "region_7d_rolling_revenue"].iloc[0]) == 50.0
    assert float(unopt_df.loc[unopt_df["order_id"] == "O-2", "region_7d_rolling_revenue"].iloc[0]) == 50.0

    # Verificar que si falla la escritura Parquet, el dataset anterior permanece intacto
    schema = pa.schema([("order_id", pa.string()), ("order_date", pa.string())])
    out_root = tmp_path / "pq_out"
    df_v1 = pd.DataFrame([{"order_id": "V1", "order_date": "2025-01-05"}])
    write_hive_partitioned_parquet(df_v1, out_root, schema, dataset_name="orders_test")

    import spark_processing.parquet_io as pio

    monkeypatch.setattr(pio, "verify_parquet_dataset", lambda *a, **kw: (False, 0))
    df_v2 = pd.DataFrame([{"order_id": "V2", "order_date": "2025-02-05"}])
    with pytest.raises(RuntimeError, match="se preserva el dataset anterior"):
        write_hive_partitioned_parquet(df_v2, out_root, schema, dataset_name="orders_test")

    # El dataset original V1 sigue intacto
    v1_file = out_root / "orders_test" / "order_year=2025" / "order_month=01" / "part-00000.parquet"
    assert v1_file.exists()
    assert pq.read_table(v1_file).to_pydict()["order_id"] == ["V1"]

    # Verificar que spark_job.py usa LEFT JOIN con dimensiones y Window determinista
    sj = (PROJECT_ROOT / "src" / "spark_processing" / "spark_job.py").read_text(encoding="utf-8")
    assert 'join(F.broadcast(prod_pruned), on="product_id", how="left")' in sj
    assert 'join(F.broadcast(store_pruned), on="store_id", how="left")' in sj
    assert 'Window.partitionBy("order_id").orderBy(' in sj


@pytest.mark.parametrize("use_polars", [True, False])
def test_sub_cent_unit_price_quarantined_after_decimal_rounding(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, use_polars: bool
) -> None:
    """Precios que redondean a 0.00 (0.00001, 0.004) deben ir a cuarentena; 0.01 (y 0.005 HALF_UP) se aceptan."""
    import spark_processing.local_engine as le

    if not use_polars:
        monkeypatch.setattr(le, "_pl", None)

    csv_path = tmp_path / f"subcent_{use_polars}.csv"
    csv_path.write_text(
        "order_id,order_date,customer_id,product_id,store_id,channel,status,quantity,unit_price,discount_pct\n"
        "O-TINY-1,2025-02-01,C-1,P-1,S-1,web,completed,1,0.00001,0\n"
        "O-TINY-2,2025-02-01,C-1,P-1,S-1,web,completed,1,0.004,0\n"
        "O-HALFUP,2025-02-01,C-1,P-1,S-1,web,completed,1,0.005,0\n"
        "O-CENT,2025-02-01,C-1,P-1,S-1,web,completed,2,0.01,0\n",
        encoding="utf-8",
    )

    clean_df, quarantine_df, rows_read, dups = le._clean_orders_csv(csv_path, max_mb=10)
    assert rows_read == 4
    assert dups == 0
    assert set(clean_df["order_id"].tolist()) == {"O-HALFUP", "O-CENT"}
    assert all(float(p) == 0.01 for p in clean_df["unit_price"].tolist())
    assert set(quarantine_df["order_id"].tolist()) == {"O-TINY-1", "O-TINY-2"}
    assert all("invalid_unit_price" in r for r in quarantine_df["rejection_reason"].tolist())

    # Verificar que spark_job.py también redondea unit_price antes de validar <= 0
    sj = (PROJECT_ROOT / "src" / "spark_processing" / "spark_job.py").read_text(encoding="utf-8")
    assert "decimal(38, 10)" in sj and "F.round(" in sj
