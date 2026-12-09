"""Orquestador y punto de entrada CLI para el Data Lake básico en GCP."""

from __future__ import annotations

import argparse
import sys
import uuid
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path

from gcp_data_lake.config import DataLakeConfig, load_config
from gcp_data_lake.ingest_raw import ingest_to_raw
from gcp_data_lake.load_bigquery import BigQueryLoadResult, load_parquet_to_bigquery
from gcp_data_lake.logger import configure_logging, get_logger
from gcp_data_lake.storage import build_storage_backend
from gcp_data_lake.transform_parquet import save_quarantine, transform_raw_to_parquet


@dataclass(frozen=True)
class PipelineSummary:
    run_id: str
    storage_mode: str
    raw_files_ingested: int
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duplicates_removed: int
    parquet_files_written: int
    bigquery_loaded: bool
    bigquery_rows: int = 0


def run_pipeline(
    config: DataLakeConfig,
    source_path: Path | None = None,
    ingestion_date: date | None = None,
    skip_bigquery: bool = False,
) -> PipelineSummary:
    """Ejecuta el flujo completo: Source -> Raw -> PyArrow Parquet (Processed) -> BigQuery."""
    configure_logging(config.log_level)
    logger = get_logger("gcp_data_lake.pipeline")
    run_id = str(uuid.uuid4())
    source = source_path or config.source_data_dir

    logger.info(
        "Iniciando Data Lake pipeline | run_id=%s | mode=%s | source=%s",
        run_id,
        config.storage_mode,
        source,
    )

    storage = build_storage_backend(config)

    raw_keys = ingest_to_raw(
        source_path=source,
        storage=storage,
        raw_prefix=config.raw_prefix,
        ingestion_date=ingestion_date,
        max_file_size_mb=config.max_input_file_mb,
    )

    transform_result = transform_raw_to_parquet(
        storage=storage,
        raw_prefix=config.raw_prefix,
        processed_prefix=config.processed_prefix,
        compression=config.parquet_compression,
        max_file_size_mb=config.max_input_file_mb,
    )
    save_quarantine(transform_result.quarantine_df, config.quarantine_dir, run_id)

    bq_result: BigQueryLoadResult | None = None
    if config.storage_mode == "gcs" and not skip_bigquery:
        bq_result = load_parquet_to_bigquery(
            gcp_config=config.gcp,
            processed_prefix=config.processed_prefix,
        )
    else:
        logger.info(
            "Carga en BigQuery omitida (storage_mode=%s, skip_bigquery=%s).",
            config.storage_mode,
            skip_bigquery,
        )

    summary = PipelineSummary(
        run_id=run_id,
        storage_mode=config.storage_mode,
        raw_files_ingested=len(raw_keys),
        rows_read=transform_result.rows_read,
        rows_valid=transform_result.rows_valid,
        rows_quarantined=transform_result.rows_quarantined,
        duplicates_removed=transform_result.duplicates_removed,
        parquet_files_written=len(transform_result.parquet_keys),
        bigquery_loaded=bq_result is not None,
        bigquery_rows=bq_result.rows_loaded if bq_result else 0,
    )
    logger.info(
        "Pipeline finalizado | run_id=%s | raw=%d | leídas=%d | válidas=%d | cuarentena=%d | duplicados=%d | parquet=%d | bq=%s",
        summary.run_id,
        summary.raw_files_ingested,
        summary.rows_read,
        summary.rows_valid,
        summary.rows_quarantined,
        summary.duplicates_removed,
        summary.parquet_files_written,
        summary.bigquery_loaded,
    )
    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Data Lake básico en GCP (CSV/JSON -> raw -> PyArrow Parquet -> BigQuery)."
    )
    parser.add_argument(
        "--source",
        type=Path,
        default=None,
        help="Archivo CSV/JSON o directorio de origen (por defecto SOURCE_DATA_DIR).",
    )
    parser.add_argument(
        "--storage-mode",
        choices=["local", "gcs"],
        default=None,
        help="Sobrescribe STORAGE_MODE ('local' o 'gcs').",
    )
    parser.add_argument(
        "--ingestion-date",
        type=date.fromisoformat,
        default=None,
        help="Fecha de partición raw en formato YYYY-MM-DD (por defecto hoy).",
    )
    parser.add_argument(
        "--skip-bigquery",
        action="store_true",
        help="Omite la creación/carga de tablas en BigQuery incluso en modo 'gcs'.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("gcp_data_lake.pipeline")
    try:
        config = load_config()
        if args.storage_mode:
            config = replace(config, storage_mode=args.storage_mode)
        configure_logging(config.log_level)
        run_pipeline(
            config=config,
            source_path=args.source,
            ingestion_date=args.ingestion_date,
            skip_bigquery=args.skip_bigquery,
        )
        return 0
    except Exception as exc:
        logger.error("Error ejecutando el pipeline del Data Lake: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
