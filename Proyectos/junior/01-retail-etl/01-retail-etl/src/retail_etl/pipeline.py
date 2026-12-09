"""Orquestador y punto de entrada CLI para el pipeline ETL de ventas minoristas."""

from __future__ import annotations

import argparse
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from retail_etl.config import PipelineConfig, load_config
from retail_etl.extract import extract_csv_files
from retail_etl.load import (
    LoadError,
    RunMetrics,
    connect_with_retries,
    ensure_schema,
    record_etl_run,
    upsert_sales,
)
from retail_etl.logger import configure_logging, get_logger
from retail_etl.transform import save_quarantine, transform_sales


def run_pipeline(
    config: PipelineConfig,
    input_path: Path | None = None,
    dry_run: bool = False,
    skip_schema_init: bool = False,
) -> RunMetrics:
    """Ejecuta el flujo completo Extract -> Transform -> Quarantine -> Load."""
    configure_logging(config.log_level)
    logger = get_logger("retail_etl.pipeline")
    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc)
    metrics = RunMetrics(run_id=run_id, started_at=started_at)
    source = input_path or config.raw_data_dir

    logger.info("Iniciando ejecución ETL | run_id=%s | dry_run=%s | source=%s", run_id, dry_run, source)

    conn = None
    try:
        if not dry_run and not config.db.password:
            raise LoadError(
                "POSTGRES_PASSWORD no está configurado. Definilo en `.env` o variables de entorno."
            )

        raw_df, files = extract_csv_files(source, max_file_size_mb=config.max_input_file_mb)
        metrics.files_processed = len(files)
        metrics.rows_read = len(raw_df)

        result = transform_sales(raw_df)
        metrics.rows_valid = len(result.valid_df)
        metrics.rows_quarantined = len(result.quarantine_df)
        metrics.rows_duplicates = result.duplicates_removed

        save_quarantine(result.quarantine_df, config.quarantine_dir, run_id)

        if dry_run:
            logger.info("Modo --dry-run activo: se omite la carga en PostgreSQL.")
        else:
            conn = connect_with_retries(config.db)
            if not skip_schema_init:
                ensure_schema(conn, config.schema_sql_path)
            record_etl_run(conn, metrics)
            metrics.rows_loaded = upsert_sales(
                conn, result.valid_df, batch_size=config.load_batch_size
            )

        metrics.status = "SUCCESS"
        metrics.finished_at = datetime.now(timezone.utc)
        metrics.duration_seconds = round(
            (metrics.finished_at - metrics.started_at).total_seconds(), 3
        )

        if conn is not None:
            record_etl_run(conn, metrics)

        logger.info(
            "Ejecución finalizada | run_id=%s | status=%s | archivos=%d | leídas=%d | válidas=%d | cuarentena=%d | duplicados=%d | cargadas=%d | duración=%.3fs",
            metrics.run_id,
            metrics.status,
            metrics.files_processed,
            metrics.rows_read,
            metrics.rows_valid,
            metrics.rows_quarantined,
            metrics.rows_duplicates,
            metrics.rows_loaded,
            metrics.duration_seconds,
        )
        return metrics

    except Exception as exc:
        metrics.status = "FAILED"
        metrics.error_message = str(exc)
        metrics.finished_at = datetime.now(timezone.utc)
        metrics.duration_seconds = round(
            (metrics.finished_at - metrics.started_at).total_seconds(), 3
        )
        logger.exception("Ejecución fallida | run_id=%s | error=%s", run_id, exc)
        if conn is not None:
            try:
                conn.rollback()
                record_etl_run(conn, metrics)
            except Exception:
                logger.exception("No se pudo persistir el estado FAILED en retail.etl_runs.")
        raise
    finally:
        if conn is not None:
            conn.close()


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Pipeline ETL idempotente de ventas minoristas (CSV -> PostgreSQL)."
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=None,
        help="Archivo CSV o directorio con CSVs (por defecto RAW_DATA_DIR).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Ejecuta extracción, transformación y cuarentena sin escribir en PostgreSQL.",
    )
    parser.add_argument(
        "--skip-schema-init",
        action="store_true",
        help="Omite la ejecución automática de sql/01_schema.sql.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("retail_etl.pipeline")
    try:
        config = load_config()
        run_pipeline(
            config=config,
            input_path=args.input,
            dry_run=args.dry_run,
            skip_schema_init=args.skip_schema_init,
        )
        return 0
    except Exception as exc:
        logger.error("Fallo en CLI retail-etl: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
