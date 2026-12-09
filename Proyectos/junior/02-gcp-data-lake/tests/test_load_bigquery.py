"""Pruebas unitarias para la carga y tabla externa en BigQuery (con mocks)."""

from __future__ import annotations

from unittest.mock import MagicMock

from gcp_data_lake.config import GCPConfig
from gcp_data_lake.load_bigquery import load_parquet_to_bigquery


def test_load_parquet_to_bigquery_creates_external_and_native_tables() -> None:
    gcp_cfg = GCPConfig(
        project_id="demo-project",
        location="US",
        bucket_name="demo-bucket",
        bq_dataset="retail_datalake",
        bq_table="orders_processed",
        bq_external_table="orders_external",
    )

    mock_client = MagicMock()
    mock_job = MagicMock()
    mock_client.load_table_from_uri.return_value = mock_job
    mock_dest_table = MagicMock()
    mock_dest_table.num_rows = 9
    mock_client.get_table.return_value = mock_dest_table

    result = load_parquet_to_bigquery(gcp_cfg, processed_prefix="processed", client=mock_client)

    assert result.dataset_id == "demo-project.retail_datalake"
    assert result.native_table_id == "demo-project.retail_datalake.orders_processed"
    assert result.external_table_id == "demo-project.retail_datalake.orders_external"
    assert result.rows_loaded == 9

    mock_client.create_dataset.assert_called_once()
    mock_client.create_table.assert_called_once()
    mock_client.load_table_from_uri.assert_called_once()
    load_uri_arg = mock_client.load_table_from_uri.call_args.args[0]
    load_job_config = mock_client.load_table_from_uri.call_args.kwargs["job_config"]
    assert load_uri_arg == "gs://demo-bucket/processed/orders/*.parquet"
    assert mock_client.load_table_from_uri.call_args.kwargs["location"] == "US"
    assert load_job_config.hive_partitioning is not None
    assert load_job_config.hive_partitioning.source_uri_prefix == "gs://demo-bucket/processed/orders"
    mock_job.result.assert_called_once()


def test_load_parquet_to_bigquery_propagates_non_us_location_and_ps1_grant_syntax(
    monkeypatch,
) -> None:
    from pathlib import Path
    from gcp_data_lake.config import load_config

    monkeypatch.delenv("GCP_LOCATION", raising=False)
    monkeypatch.setenv("BQ_LOCATION", "southamerica-east1")
    cfg = load_config()
    assert cfg.gcp.location == "southamerica-east1"

    mock_client = MagicMock()
    mock_client.load_table_from_uri.return_value = MagicMock()
    mock_client.get_table.return_value = MagicMock(num_rows=4)
    load_parquet_to_bigquery(cfg.gcp, client=mock_client)
    assert mock_client.load_table_from_uri.call_args.kwargs["location"] == "southamerica-east1"

    ps1 = (Path(__file__).resolve().parents[1] / "scripts" / "setup_gcp.ps1").read_text(encoding="utf-8")
    # En PowerShell \` corrompe el SQL con \r; debe usarse doble backtick (``)
    assert r"\`" not in ps1
    assert "``roles/bigquery.dataEditor``" in ps1
