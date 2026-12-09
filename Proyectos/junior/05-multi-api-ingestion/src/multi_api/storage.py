"""Persistencia unificada e idempotente en SQLite local, PostgreSQL y BigQuery opcional."""

from __future__ import annotations

import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import asdict
from typing import Any, Iterator

import psycopg

from multi_api.config import BigQueryConfig, IngestionConfig
from multi_api.logger import get_logger
from multi_api.models import IngestionRunStatus, UnifiedRecord

logger = get_logger(__name__)

SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS unified_metrics (
    record_id        TEXT PRIMARY KEY,
    source_api       TEXT NOT NULL,
    endpoint         TEXT NOT NULL,
    entity_type      TEXT NOT NULL,
    entity_key       TEXT NOT NULL,
    metric_name      TEXT NOT NULL,
    metric_value     REAL NOT NULL,
    unit             TEXT NOT NULL,
    event_timestamp  TEXT NOT NULL,
    extracted_at     TEXT NOT NULL,
    payload_json     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS ingestion_runs (
    run_id            TEXT NOT NULL,
    source_api        TEXT NOT NULL,
    endpoint          TEXT NOT NULL,
    status            TEXT NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    pages_fetched     INTEGER NOT NULL DEFAULT 0,
    records_extracted INTEGER NOT NULL DEFAULT 0,
    records_loaded    INTEGER NOT NULL DEFAULT 0,
    started_at        TEXT NOT NULL,
    finished_at       TEXT NOT NULL,
    duration_seconds  REAL NOT NULL,
    error_message     TEXT,
    PRIMARY KEY (run_id, source_api)
);
"""

# Consultas SQL estáticas por dialecto (sin f-strings / Bandit B608 clean)
SQL_BY_DIALECT: dict[str, dict[str, str]] = {
    "sqlite": {
        "upsert_metric": """
            INSERT INTO unified_metrics (
                record_id, source_api, endpoint, entity_type, entity_key,
                metric_name, metric_value, unit, event_timestamp, extracted_at, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (record_id) DO UPDATE SET
                metric_value    = EXCLUDED.metric_value,
                unit            = EXCLUDED.unit,
                event_timestamp = EXCLUDED.event_timestamp,
                extracted_at    = EXCLUDED.extracted_at,
                payload_json    = EXCLUDED.payload_json
        """,
        "upsert_run": """
            INSERT INTO ingestion_runs (
                run_id, source_api, endpoint, status, pages_fetched,
                records_extracted, records_loaded, started_at, finished_at,
                duration_seconds, error_message
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (run_id, source_api) DO UPDATE SET
                status            = EXCLUDED.status,
                pages_fetched     = EXCLUDED.pages_fetched,
                records_extracted = EXCLUDED.records_extracted,
                records_loaded    = EXCLUDED.records_loaded,
                finished_at       = EXCLUDED.finished_at,
                duration_seconds  = EXCLUDED.duration_seconds,
                error_message     = EXCLUDED.error_message
        """,
        "count_by_source": (
            "SELECT source_api, COUNT(*) FROM unified_metrics GROUP BY source_api ORDER BY source_api"
        ),
    },
    "postgres": {
        "upsert_metric": """
            INSERT INTO api_hub.unified_metrics (
                record_id, source_api, endpoint, entity_type, entity_key,
                metric_name, metric_value, unit, event_timestamp, extracted_at, payload_json
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (record_id) DO UPDATE SET
                metric_value    = EXCLUDED.metric_value,
                unit            = EXCLUDED.unit,
                event_timestamp = EXCLUDED.event_timestamp,
                extracted_at    = EXCLUDED.extracted_at,
                payload_json    = EXCLUDED.payload_json
        """,
        "upsert_run": """
            INSERT INTO api_hub.ingestion_runs (
                run_id, source_api, endpoint, status, pages_fetched,
                records_extracted, records_loaded, started_at, finished_at,
                duration_seconds, error_message
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run_id, source_api) DO UPDATE SET
                status            = EXCLUDED.status,
                pages_fetched     = EXCLUDED.pages_fetched,
                records_extracted = EXCLUDED.records_extracted,
                records_loaded    = EXCLUDED.records_loaded,
                finished_at       = EXCLUDED.finished_at,
                duration_seconds  = EXCLUDED.duration_seconds,
                error_message     = EXCLUDED.error_message
        """,
        "count_by_source": (
            "SELECT source_api, COUNT(*) FROM api_hub.unified_metrics GROUP BY source_api ORDER BY source_api"
        ),
    },
}


class UnifiedMetricsRepository:
    """Repositorio SQL estático 100% parametrizado (OWASP A03) para SQLite y PostgreSQL."""

    def __init__(self, config: IngestionConfig) -> None:
        self.config = config
        self.is_postgres = config.storage_backend == "postgres"
        self.sql = SQL_BY_DIALECT["postgres" if self.is_postgres else "sqlite"]

    @contextmanager
    def _connect(self) -> Iterator[Any]:
        if self.is_postgres:
            if not self.config.postgres.password:
                raise ValueError(
                    "POSTGRES_PASSWORD no está configurado. Definilo en `.env` o variables de entorno."
                )
            last_exc: Exception | None = None
            conn = None
            for attempt in range(1, self.config.postgres.max_retries + 1):
                try:
                    conn = psycopg.connect(self.config.postgres.dsn)
                    break
                except Exception as exc:
                    last_exc = exc
                    logger.warning(
                        "Intento %d/%d fallido al conectar con PostgreSQL: %s",
                        attempt,
                        self.config.postgres.max_retries,
                        type(exc).__name__,
                    )
                    if attempt < self.config.postgres.max_retries:
                        time.sleep(self.config.postgres.retry_delay_seconds)
            if conn is None:
                raise ConnectionError(
                    f"No se pudo conectar a PostgreSQL tras {self.config.postgres.max_retries} intentos."
                ) from last_exc
            with conn:
                yield conn
            return
        self.config.sqlite_db_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(self.config.sqlite_db_path, timeout=15.0)) as conn:
            conn.execute("PRAGMA busy_timeout = 10000;")
            conn.execute("PRAGMA journal_mode = WAL;")
            yield conn

    def init_schema(self) -> None:
        with self._connect() as conn:
            if self.is_postgres:
                ddl = (self.config.sql_dir / "01_schema_postgres.sql").read_text(encoding="utf-8")
                with conn.cursor() as cur:
                    cur.execute(ddl)
            else:
                conn.executescript(SQLITE_DDL)
            conn.commit()

    def upsert_records(self, records: list[UnifiedRecord]) -> int:
        if not records:
            return 0
        rows = [
            (
                r.record_id,
                r.source_api,
                r.endpoint,
                r.entity_type,
                r.entity_key,
                r.metric_name,
                float(r.metric_value),
                r.unit,
                r.event_timestamp,
                r.extracted_at,
                r.payload_json,
            )
            for r in records
        ]
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.executemany(self.sql["upsert_metric"], rows)
            conn.commit()
        return len(rows)

    def record_run(self, status: IngestionRunStatus) -> None:
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(
                    self.sql["upsert_run"],
                    (
                        status.run_id,
                        status.source_api,
                        status.endpoint,
                        status.status,
                        status.pages_fetched,
                        status.records_extracted,
                        status.records_loaded,
                        status.started_at,
                        status.finished_at,
                        status.duration_seconds,
                        status.error_message,
                    ),
                )
            conn.commit()

    def count_by_source(self) -> dict[str, int]:
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(self.sql["count_by_source"])
                return {str(src): int(cnt) for src, cnt in cur.fetchall()}


def export_records_to_bigquery(
    records: list[UnifiedRecord],
    bq_config: BigQueryConfig,
    client: Any = None,
) -> int:
    """Exporta registros normalizados hacia BigQuery asegurando dataset y tabla destino (evita 404)."""
    if not records:
        return 0
    dataset_id = f"{bq_config.project_id}.{bq_config.dataset}"
    table_id = f"{dataset_id}.{bq_config.table}"
    if client is None:
        from google.cloud import bigquery

        client = bigquery.Client(project=bq_config.project_id)
        ds = bigquery.Dataset(dataset_id)
        ds.location = bq_config.location
        client.create_dataset(ds, exists_ok=True)
        schema = [
            bigquery.SchemaField("record_id", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("source_api", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("endpoint", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("entity_type", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("entity_key", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("metric_name", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("metric_value", "FLOAT64", mode="REQUIRED"),
            bigquery.SchemaField("unit", "STRING", mode="REQUIRED"),
            bigquery.SchemaField("event_timestamp", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("extracted_at", "TIMESTAMP", mode="REQUIRED"),
            bigquery.SchemaField("payload_json", "STRING", mode="REQUIRED"),
        ]
        tbl = bigquery.Table(table_id, schema=schema)
        client.create_table(tbl, exists_ok=True)

    rows = [asdict(r) for r in records]
    errors = client.insert_rows_json(table_id, rows)
    if errors:
        raise RuntimeError(f"Errores insertando en BigQuery ({table_id}): {errors[:3]}")
    logger.info("Exportados %d registros a BigQuery (%s).", len(rows), table_id)
    return len(rows)
