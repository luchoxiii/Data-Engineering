"""Módulo de carga y exposición en BigQuery (tabla externa y tabla nativa desde Parquet)."""

from __future__ import annotations

from dataclasses import dataclass

from gcp_data_lake.config import GCPConfig
from gcp_data_lake.logger import get_logger

logger = get_logger(__name__)


@dataclass(frozen=True)
class BigQueryLoadResult:
    dataset_id: str
    native_table_id: str
    external_table_id: str
    rows_loaded: int


def load_parquet_to_bigquery(
    gcp_config: GCPConfig,
    processed_prefix: str = "processed",
    client=None,
) -> BigQueryLoadResult:
    """Crea dataset, tabla externa Hive-particionada y carga tabla nativa en BigQuery."""
    from google.cloud import bigquery

    bq = client or bigquery.Client(project=gcp_config.project_id)
    dataset_ref = f"{gcp_config.project_id}.{gcp_config.bq_dataset}"
    native_table_ref = f"{dataset_ref}.{gcp_config.bq_table}"
    external_table_ref = f"{dataset_ref}.{gcp_config.bq_external_table}"

    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = gcp_config.location
    bq.create_dataset(dataset, exists_ok=True)
    logger.info("Dataset BigQuery verificado: %s (%s)", dataset_ref, gcp_config.location)

    base_uri = f"gs://{gcp_config.bucket_name}/{processed_prefix.strip('/')}/orders"
    source_uri = f"{base_uri}/*.parquet"

    # 1. Tabla externa sobre Parquet particionado estilo Hive en Cloud Storage
    external_config = bigquery.ExternalConfig("PARQUET")
    external_config.source_uris = [source_uri]
    hive_opts = bigquery.HivePartitioningOptions()
    hive_opts.mode = "AUTO"
    hive_opts.source_uri_prefix = base_uri
    hive_opts.require_partition_filter = False
    external_config.hive_partitioning = hive_opts

    ext_table = bigquery.Table(external_table_ref)
    ext_table.external_data_configuration = external_config
    bq.create_table(ext_table, exists_ok=True)
    logger.info("Tabla externa BigQuery verificada: %s -> %s", external_table_ref, source_uri)

    # 2. Carga idempotente (WRITE_TRUNCATE) hacia tabla nativa particionada y clusterizada
    # Incluye hive_partitioning y location explícita para evitar Location mismatch fuera de US.
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        hive_partitioning=hive_opts,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="order_date",
        ),
        clustering_fields=["category", "channel"],
    )
    load_job = bq.load_table_from_uri(
        source_uri,
        native_table_ref,
        location=gcp_config.location,
        job_config=job_config,
    )
    load_job.result()

    dest_table = bq.get_table(native_table_ref)
    rows_loaded = int(dest_table.num_rows or 0)
    logger.info("Carga nativa en BigQuery completada: %s (%d filas)", native_table_ref, rows_loaded)

    return BigQueryLoadResult(
        dataset_id=dataset_ref,
        native_table_id=native_table_ref,
        external_table_id=external_table_ref,
        rows_loaded=rows_loaded,
    )
