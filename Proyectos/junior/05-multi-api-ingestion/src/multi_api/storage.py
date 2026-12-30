"""Persistencia unificada e idempotente en SQLite local, PostgreSQL y BigQuery opcional."""

from __future__ import annotations

import re
import sqlite3
import time
import uuid
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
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

def _normalize_iso_utc(ts: str) -> str:
    """Normaliza timestamps ISO-8601 a UTC fijo (`YYYY-MM-DDTHH:MM:SS.ffffffZ`) para comparación cronológica exacta."""
    text = ts.strip()
    if text.endswith(("Z", "z")):
        text = f"{text[:-1]}+00:00"
    dt = datetime.fromisoformat(text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


# Consultas SQL estáticas por dialecto (sin f-strings / Bandit B608 clean)
SQL_BY_DIALECT: dict[str, dict[str, str]] = {
    "sqlite": {
        "upsert_metric": """
            INSERT INTO unified_metrics (
                record_id, source_api, endpoint, entity_type, entity_key,
                metric_name, metric_value, unit, event_timestamp, extracted_at, payload_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (record_id) DO UPDATE SET
                source_api      = EXCLUDED.source_api,
                endpoint        = EXCLUDED.endpoint,
                entity_type     = EXCLUDED.entity_type,
                entity_key      = EXCLUDED.entity_key,
                metric_name     = EXCLUDED.metric_name,
                metric_value    = EXCLUDED.metric_value,
                unit            = EXCLUDED.unit,
                event_timestamp = EXCLUDED.event_timestamp,
                extracted_at    = EXCLUDED.extracted_at,
                payload_json    = EXCLUDED.payload_json
            WHERE EXCLUDED.extracted_at >= unified_metrics.extracted_at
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
                source_api      = EXCLUDED.source_api,
                endpoint        = EXCLUDED.endpoint,
                entity_type     = EXCLUDED.entity_type,
                entity_key      = EXCLUDED.entity_key,
                metric_name     = EXCLUDED.metric_name,
                metric_value    = EXCLUDED.metric_value,
                unit            = EXCLUDED.unit,
                event_timestamp = EXCLUDED.event_timestamp,
                extracted_at    = EXCLUDED.extracted_at,
                payload_json    = EXCLUDED.payload_json
            WHERE EXCLUDED.extracted_at >= api_hub.unified_metrics.extracted_at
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
                _normalize_iso_utc(r.extracted_at),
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


SAFE_BQ_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{2,62}$")
SAFE_BQ_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
BIGQUERY_MERGE_SQL_TEMPLATE = """
MERGE `__TARGET_TABLE__` AS T
USING `__STAGING_TABLE__` AS S
ON T.record_id = S.record_id
WHEN MATCHED AND S.extracted_at >= T.extracted_at THEN
  UPDATE SET
    source_api      = S.source_api,
    endpoint        = S.endpoint,
    entity_type     = S.entity_type,
    entity_key      = S.entity_key,
    metric_name     = S.metric_name,
    metric_value    = S.metric_value,
    unit            = S.unit,
    event_timestamp = S.event_timestamp,
    extracted_at    = S.extracted_at,
    payload_json    = S.payload_json
WHEN NOT MATCHED THEN
  INSERT (
    record_id, source_api, endpoint, entity_type, entity_key,
    metric_name, metric_value, unit, event_timestamp, extracted_at, payload_json
  )
  VALUES (
    S.record_id, S.source_api, S.endpoint, S.entity_type, S.entity_key,
    S.metric_name, S.metric_value, S.unit, S.event_timestamp, S.extracted_at, S.payload_json
  )
"""


def export_records_to_bigquery(
    records: list[UnifiedRecord],
    bq_config: BigQueryConfig,
    client: Any = None,
) -> int:
    """Exporta registros a BigQuery de forma estrictamente idempotente vía tabla staging + SQL MERGE en record_id."""
    if not records:
        return 0
    if (
        not SAFE_BQ_PROJECT_RE.match(bq_config.project_id)
        or not SAFE_BQ_IDENT_RE.match(bq_config.dataset)
        or not SAFE_BQ_IDENT_RE.match(bq_config.table)
    ):
        raise ValueError(
            "Identificador BigQuery inválido (CWE-89): verifique project_id, dataset y table."
        )

    # Deduplicar por record_id conservando la extracción más reciente antes de enviar a BigQuery
    dedup_by_id: dict[str, tuple[str, UnifiedRecord]] = {}
    for rec in records:
        norm_ts = _normalize_iso_utc(rec.extracted_at)
        prev = dedup_by_id.get(rec.record_id)
        if prev is None or norm_ts >= prev[0]:
            dedup_by_id[rec.record_id] = (norm_ts, rec)
    rows = [
        {**asdict(rec), "extracted_at": norm_ts}
        for norm_ts, rec in dedup_by_id.values()
    ]

    dataset_id = f"{bq_config.project_id}.{bq_config.dataset}"
    table_id = f"{dataset_id}.{bq_config.table}"
    staging_table_id = f"{dataset_id}._stg_{bq_config.table}_{uuid.uuid4().hex[:12]}"

    class _FallbackDatasetSpec:
        """Representación mínima compatible con google.cloud.bigquery.Dataset para clientes mock."""

        def __init__(self, full_dataset_id: str, location: str) -> None:
            self.dataset_id = full_dataset_id
            self.location = location

    schema: Any = None
    job_config: Any = None
    bq_mod: Any = None
    try:
        from google.cloud import bigquery as _bigquery

        bq_mod = _bigquery
    except ImportError:
        bq_mod = None

    if client is None:
        if bq_mod is None:
            raise ImportError(
                "google-cloud-bigquery no está instalado. Instálelo para exportar a BigQuery."
            )
        client = bq_mod.Client(project=bq_config.project_id, location=bq_config.location)

    # Crear/verificar dataset respetando siempre bq_config.location (tanto con cliente real como inyectado)
    if hasattr(client, "create_dataset"):
        if bq_mod is not None:
            ds: Any = bq_mod.Dataset(dataset_id)
            ds.location = bq_config.location
        else:
            ds = _FallbackDatasetSpec(dataset_id, bq_config.location)
        client.create_dataset(ds, exists_ok=True)

    if bq_mod is not None:
        schema = [
            bq_mod.SchemaField("record_id", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("source_api", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("endpoint", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("entity_type", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("entity_key", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("metric_name", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("metric_value", "FLOAT64", mode="REQUIRED"),
            bq_mod.SchemaField("unit", "STRING", mode="REQUIRED"),
            bq_mod.SchemaField("event_timestamp", "TIMESTAMP", mode="REQUIRED"),
            bq_mod.SchemaField("extracted_at", "TIMESTAMP", mode="REQUIRED"),
            bq_mod.SchemaField("payload_json", "STRING", mode="REQUIRED"),
        ]
        if hasattr(client, "create_table"):
            tbl = bq_mod.Table(table_id, schema=schema)
            client.create_table(tbl, exists_ok=True)
        job_config = bq_mod.LoadJobConfig(
            schema=schema,
            write_disposition=bq_mod.WriteDisposition.WRITE_TRUNCATE,
        )

    # Ruta principal idempotente: Staging LoadJob (WRITE_TRUNCATE) + MERGE por record_id + borrado de staging
    if hasattr(client, "load_table_from_json") and hasattr(client, "query"):
        try:
            load_kwargs: dict[str, Any] = {"location": bq_config.location}
            if job_config is not None:
                load_kwargs["job_config"] = job_config
            load_job = client.load_table_from_json(rows, staging_table_id, **load_kwargs)
            load_job.result()

            merge_sql = (
                BIGQUERY_MERGE_SQL_TEMPLATE.replace("__TARGET_TABLE__", table_id)
                .replace("__STAGING_TABLE__", staging_table_id)
            )
            merge_job = client.query(merge_sql, location=bq_config.location)
            merge_job.result()
        finally:
            if hasattr(client, "delete_table"):
                client.delete_table(staging_table_id, not_found_ok=True)

        logger.info("MERGE idempotente completado en BigQuery: %d registros (%s).", len(rows), table_id)
        return len(rows)

    # Fallback para clientes streaming mínimos: usar row_ids=record_id para deduplicación best-effort
    row_ids = [r["record_id"] for r in rows]
    errors = client.insert_rows_json(table_id, rows, row_ids=row_ids)
    if errors:
        raise RuntimeError(f"Errores insertando en BigQuery ({table_id}): {errors[:3]}")
    logger.info("Exportados %d registros a BigQuery con row_ids (%s).", len(rows), table_id)
    return len(rows)
