"""Pruebas end-to-end del pipeline del Data Lake en modo local (incluyendo idempotencia)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from gcp_data_lake.config import DataLakeConfig, GCPConfig
from gcp_data_lake.pipeline import run_pipeline


def test_pipeline_end_to_end_local_is_idempotent(
    tmp_path: Path, project_source_dir: Path
) -> None:
    config = DataLakeConfig(
        storage_mode="local",
        gcp=GCPConfig(
            project_id="demo-project",
            location="US",
            bucket_name="demo-bucket",
            bq_dataset="retail_datalake",
            bq_table="orders_processed",
            bq_external_table="orders_external",
        ),
        source_data_dir=project_source_dir,
        local_lake_dir=tmp_path / "lake",
        quarantine_dir=tmp_path / "quarantine",
    )

    first = run_pipeline(config, ingestion_date=date(2025, 2, 28))
    second = run_pipeline(config, ingestion_date=date(2025, 2, 28))

    assert first.raw_files_ingested == 2
    assert first.rows_read == 15
    assert first.rows_valid == 9
    assert first.rows_quarantined == 4
    assert first.duplicates_removed == 2
    assert first.parquet_files_written == 6
    assert first.bigquery_loaded is False

    # Re-ejecutar produce exactamente los mismos conteos y archivos Parquet sin duplicar
    assert second.rows_valid == first.rows_valid
    assert second.parquet_files_written == first.parquet_files_written

    parquet_files = list((tmp_path / "lake" / "processed" / "orders").rglob("*.parquet"))
    assert len(parquet_files) == 6
