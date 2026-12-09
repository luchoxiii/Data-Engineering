"""Orquestador CLI: valida artefactos ADF (OWASP) y ejecuta el pipeline parametrizado."""

from __future__ import annotations

import argparse
import sys
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

from adf_integration.adf_validator import validate_adf_directory
from adf_integration.adls_storage import LocalADLSBackend
from adf_integration.config import ADFPipelineConfig, load_config
from adf_integration.logger import configure_logging, get_logger
from adf_integration.sql_loader import LocalSQLLoader, PipelineRunRecord
from adf_integration.transform import save_quarantine, transform_sales_csv


def run_local_adf_pipeline(
    config: ADFPipelineConfig,
    processing_date: date,
    source_file: Path | None = None,
) -> PipelineRunRecord:
    """Ejecuta el flujo parametrizado completo en modo local (ADLS Gen2 + SQL + Auditoría)."""
    configure_logging(config.log_level)
    logger = get_logger("adf_integration.pipeline")

    if config.execution_mode != "local":
        raise RuntimeError(
            "EXECUTION_MODE='azure' se ejecuta en Azure Data Factory Studio o con "
            "`az datafactory pipeline create-run`. Use `--validate-adf` para validar los JSON "
            "o `EXECUTION_MODE=local` para la emulación local."
        )

    run_id = str(uuid.uuid4())
    started_at = datetime.now(timezone.utc).isoformat()
    src_file = source_file or (config.source_data_dir / "sales_daily.csv")

    loader = LocalSQLLoader(config.local_sqlite_path)
    record = PipelineRunRecord(
        run_id=run_id,
        pipeline_name="pl_ingest_sales_to_sql",
        processing_date=processing_date.isoformat(),
        source_path=str(src_file.name),
        status="RUNNING",
        started_at_utc=started_at,
    )
    loader.record_run(record)

    try:
        # 1. Validación previa de artefactos ADF (integridad + OWASP)
        report = validate_adf_directory(config.adf_dir)
        if not report.is_valid:
            raise ValueError(f"Artefactos ADF inválidos: {'; '.join(report.errors)}")

        # 2. Actividad CopySourceToAdlsRaw
        adls = LocalADLSBackend(config.local_adls_dir, container=config.azure.storage_container)
        adls_rel_path, adls_local_file = adls.copy_to_raw(
            source_file=src_file,
            processing_date=processing_date,
            max_file_size_mb=config.max_input_file_mb,
        )
        record.source_path = adls_rel_path

        # 3. Transformación, validación y cuarentena
        result = transform_sales_csv(
            csv_path=adls_local_file,
            processing_date=processing_date,
            source_adls_path=adls_rel_path,
        )
        record.rows_read = result.rows_read
        record.rows_quarantined = len(result.quarantine_df)
        save_quarantine(result.quarantine_df, config.quarantine_dir, run_id)

        # 4. Staging + MERGE idempotente en SQL
        record.rows_loaded = loader.load_and_merge(
            valid_df=result.valid_df,
            processing_date=processing_date.isoformat(),
        )
        record.status = "SUCCEEDED"
        record.finished_at_utc = datetime.now(timezone.utc).isoformat()
        loader.record_run(record)

        logger.info(
            "Pipeline ADF finalizado | run_id=%s | status=%s | fecha=%s | leídas=%d | cargadas=%d | cuarentena=%d",
            record.run_id,
            record.status,
            record.processing_date,
            record.rows_read,
            record.rows_loaded,
            record.rows_quarantined,
        )
        return record
    except Exception as exc:
        record.status = "FAILED"
        record.finished_at_utc = datetime.now(timezone.utc).isoformat()
        record.error_message = f"{type(exc).__name__}: {exc}"[:500]
        loader.record_run(record)
        logger.exception("Pipeline ADF fallido | run_id=%s", run_id)
        raise


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Validador OWASP de artefactos ADF y ejecutor local parametrizado."
    )
    parser.add_argument(
        "--validate-adf",
        action="store_true",
        help="Valida únicamente la integridad y reglas OWASP de los JSON en adf/.",
    )
    parser.add_argument(
        "--processing-date",
        type=date.fromisoformat,
        default=date(2025, 2, 28),
        help="Fecha de procesamiento en formato YYYY-MM-DD (por defecto 2025-02-28).",
    )
    parser.add_argument(
        "--source-file",
        type=Path,
        default=None,
        help="Ruta al CSV de origen (por defecto data/source/sales_daily.csv).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("adf_integration.pipeline")
    try:
        config = load_config()
        configure_logging(config.log_level)

        if args.validate_adf:
            report = validate_adf_directory(config.adf_dir)
            if not report.is_valid:
                for err in report.errors:
                    logger.error("Error ADF: %s", err)
                return 1
            logger.info(
                "Artefactos ADF válidos (OWASP OK): linked_services=%d | datasets=%d | pipelines=%d | triggers=%d",
                len(report.linked_services),
                len(report.datasets),
                len(report.pipelines),
                len(report.triggers),
            )
            return 0

        run_local_adf_pipeline(
            config=config,
            processing_date=args.processing_date,
            source_file=args.source_file,
        )
        return 0
    except Exception as exc:
        logger.error("Fallo en CLI adf-pipeline: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
