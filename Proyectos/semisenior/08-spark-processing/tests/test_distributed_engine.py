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
