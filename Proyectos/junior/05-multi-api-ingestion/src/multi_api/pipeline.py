"""Orquestador multi-API con aislamiento de fallos por fuente y CLI."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import asdict, dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Protocol

from multi_api.config import IngestionConfig, load_config
from multi_api.connectors.catalog_api import CatalogAPIConnector
from multi_api.connectors.fx_rates_api import FXRatesAPIConnector
from multi_api.connectors.weather_api import WeatherAPIConnector
from multi_api.http_client import ResilientHTTPClient
from multi_api.logger import configure_logging, get_logger
from multi_api.models import ConnectorExtractResult, IngestionRunStatus, UnifiedRecord
from multi_api.storage import UnifiedMetricsRepository, export_records_to_bigquery


class APIConnector(Protocol):
    source_api: str
    endpoint: str

    def fetch_and_normalize(
        self,
        client: ResilientHTTPClient | None = None,
        offline_fixture: Path | None = None,
    ) -> ConnectorExtractResult:
        ...


@dataclass(frozen=True)
class MultiAPIRunSummary:
    run_id: str
    backend: str
    offline_mode: bool
    sources_succeeded: int
    sources_failed: int
    total_records_loaded: int
    source_statuses: list[IngestionRunStatus]


def build_default_connectors(config: IngestionConfig) -> list[tuple[APIConnector, Path]]:
    samples = config.sample_responses_dir
    return [
        (
            WeatherAPIConnector(
                endpoint=config.weather_url,
                api_key=config.credentials.weather_api_key,
            ),
            samples / "weather_open_meteo.json",
        ),
        (
            FXRatesAPIConnector(
                endpoint=config.fx_url,
                api_key=config.credentials.fx_api_key,
            ),
            samples / "fx_frankfurter.json",
        ),
        (
            CatalogAPIConnector(
                endpoint=config.catalog_url,
                api_key=config.credentials.catalog_api_key,
                max_pages=config.http.max_pages,
            ),
            samples / "catalog_dummyjson.json",
        ),
    ]


def run_multi_api_ingestion(
    config: IngestionConfig,
    offline_mode: bool = False,
    connectors: list[tuple[APIConnector, Path | None]] | None = None,
    http_client: ResilientHTTPClient | None = None,
) -> MultiAPIRunSummary:
    """Ejecuta todos los conectores de forma aislada: el fallo de una API no bloquea las demás."""
    configure_logging(config.log_level)
    logger = get_logger("multi_api.pipeline")

    run_id = str(uuid.uuid4())
    repo = UnifiedMetricsRepository(config)
    repo.init_schema()

    active_connectors = connectors if connectors is not None else build_default_connectors(config)
    statuses: list[IngestionRunStatus] = []
    all_loaded_records: list[UnifiedRecord] = []

    owns_client = http_client is None and not offline_mode
    client = http_client or (None if offline_mode else ResilientHTTPClient(config.http))

    try:
        for connector, fixture_path in active_connectors:
            started_dt = datetime.now(timezone.utc)
            try:
                extract_res = connector.fetch_and_normalize(
                    client=client,
                    offline_fixture=fixture_path if offline_mode else None,
                )
                finished_dt = datetime.now(timezone.utc)
                if not extract_res.records:
                    status = IngestionRunStatus(
                        run_id=run_id,
                        source_api=connector.source_api,
                        endpoint=connector.endpoint,
                        status="FAILED",
                        pages_fetched=extract_res.pages_fetched,
                        records_extracted=0,
                        records_loaded=0,
                        started_at=started_dt.isoformat(),
                        finished_at=finished_dt.isoformat(),
                        duration_seconds=round((finished_dt - started_dt).total_seconds(), 3),
                        error_message=(
                            f"EmptyExtractionError: La API '{connector.source_api}' devolvió 0 registros válidos."
                        ),
                    )
                    logger.error(
                        "API SIN REGISTROS (marcada FAILED y aislada) | source=%s | páginas=%d",
                        status.source_api,
                        status.pages_fetched,
                    )
                else:
                    loaded = repo.upsert_records(extract_res.records)
                    all_loaded_records.extend(extract_res.records)
                    finished_dt = datetime.now(timezone.utc)
                    status = IngestionRunStatus(
                        run_id=run_id,
                        source_api=connector.source_api,
                        endpoint=connector.endpoint,
                        status="SUCCESS",
                        pages_fetched=extract_res.pages_fetched,
                        records_extracted=len(extract_res.records),
                        records_loaded=loaded,
                        started_at=started_dt.isoformat(),
                        finished_at=finished_dt.isoformat(),
                        duration_seconds=round((finished_dt - started_dt).total_seconds(), 3),
                    )
                    logger.info(
                        "API OK | source=%s | páginas=%d | cargados=%d | duración=%.3fs",
                        status.source_api,
                        status.pages_fetched,
                        status.records_loaded,
                        status.duration_seconds,
                    )
            except Exception as exc:
                finished_dt = datetime.now(timezone.utc)
                status = IngestionRunStatus(
                    run_id=run_id,
                    source_api=connector.source_api,
                    endpoint=connector.endpoint,
                    status="FAILED",
                    pages_fetched=0,
                    records_extracted=0,
                    records_loaded=0,
                    started_at=started_dt.isoformat(),
                    finished_at=finished_dt.isoformat(),
                    duration_seconds=round((finished_dt - started_dt).total_seconds(), 3),
                    error_message=f"{type(exc).__name__}: {exc}"[:500],
                )
                logger.error(
                    "API FALLIDA (aislada, el pipeline continúa) | source=%s | error=%s",
                    connector.source_api,
                    status.error_message,
                )

            repo.record_run(status)
            statuses.append(status)

        if config.bigquery.enabled and all_loaded_records:
            export_records_to_bigquery(all_loaded_records, config.bigquery)
    finally:
        if owns_client and client is not None:
            client.close()

    succeeded = sum(1 for s in statuses if s.status == "SUCCESS")
    failed = sum(1 for s in statuses if s.status == "FAILED")
    total_loaded = sum(s.records_loaded for s in statuses)

    logger.info(
        "Ingesta multi-API finalizada | run_id=%s | ok=%d | fallidas=%d | registros=%d",
        run_id,
        succeeded,
        failed,
        total_loaded,
    )
    return MultiAPIRunSummary(
        run_id=run_id,
        backend=config.storage_backend,
        offline_mode=offline_mode,
        sources_succeeded=succeeded,
        sources_failed=failed,
        total_records_loaded=total_loaded,
        source_statuses=statuses,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Ingesta resiliente de múltiples APIs REST hacia SQLite/PostgreSQL/BigQuery."
    )
    parser.add_argument(
        "--offline-demo",
        action="store_true",
        help="Usa las respuestas JSON de ejemplo en data/sample_responses/ sin acceso a internet.",
    )
    parser.add_argument(
        "--backend",
        choices=["sqlite", "postgres"],
        default=None,
        help="Sobrescribe STORAGE_BACKEND ('sqlite' o 'postgres').",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Devuelve código de salida 1 si al menos una API falla (por defecto tolera fallos parciales).",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Imprime el resumen de ejecución en formato JSON.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("multi_api.pipeline")
    try:
        config = load_config()
        if args.backend:
            config = replace(config, storage_backend=args.backend)

        summary = run_multi_api_ingestion(config=config, offline_mode=args.offline_demo)
    except Exception:
        logger.exception("Error fatal ejecutando la ingesta multi-API.")
        return 1

    if args.json_summary:
        print(json.dumps(asdict(summary), indent=2, ensure_ascii=False))

    if summary.sources_succeeded == 0:
        return 1
    if args.strict and summary.sources_failed > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
