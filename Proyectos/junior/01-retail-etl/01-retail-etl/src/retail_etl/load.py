"""Módulo de carga idempotente en PostgreSQL y registro de auditoría de ejecuciones."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

import pandas as pd
import psycopg

from retail_etl.config import DatabaseConfig
from retail_etl.logger import get_logger

logger = get_logger(__name__)

UPSERT_SALES_SQL = """
INSERT INTO retail.sales (
    transaction_id,
    sale_date,
    store_id,
    customer_id,
    product_id,
    product_name,
    category,
    quantity,
    unit_price,
    discount_pct,
    total_amount,
    payment_method,
    source_file,
    updated_at
)
VALUES (
    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NOW()
)
ON CONFLICT (transaction_id) DO UPDATE SET
    sale_date      = EXCLUDED.sale_date,
    store_id       = EXCLUDED.store_id,
    customer_id    = EXCLUDED.customer_id,
    product_id     = EXCLUDED.product_id,
    product_name   = EXCLUDED.product_name,
    category       = EXCLUDED.category,
    quantity       = EXCLUDED.quantity,
    unit_price     = EXCLUDED.unit_price,
    discount_pct   = EXCLUDED.discount_pct,
    total_amount   = EXCLUDED.total_amount,
    payment_method = EXCLUDED.payment_method,
    source_file    = EXCLUDED.source_file,
    updated_at     = NOW();
"""

UPSERT_RUN_SQL = """
INSERT INTO retail.etl_runs (
    run_id,
    started_at,
    finished_at,
    status,
    files_processed,
    rows_read,
    rows_valid,
    rows_quarantined,
    rows_duplicates,
    rows_loaded,
    duration_seconds,
    error_message
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (run_id) DO UPDATE SET
    finished_at      = EXCLUDED.finished_at,
    status           = EXCLUDED.status,
    files_processed  = EXCLUDED.files_processed,
    rows_read        = EXCLUDED.rows_read,
    rows_valid       = EXCLUDED.rows_valid,
    rows_quarantined = EXCLUDED.rows_quarantined,
    rows_duplicates  = EXCLUDED.rows_duplicates,
    rows_loaded      = EXCLUDED.rows_loaded,
    duration_seconds = EXCLUDED.duration_seconds,
    error_message    = EXCLUDED.error_message;
"""


@dataclass
class RunMetrics:
    run_id: str
    started_at: datetime
    status: str = "RUNNING"
    finished_at: datetime | None = None
    files_processed: int = 0
    rows_read: int = 0
    rows_valid: int = 0
    rows_quarantined: int = 0
    rows_duplicates: int = 0
    rows_loaded: int = 0
    duration_seconds: float | None = None
    error_message: str | None = None


class LoadError(Exception):
    """Error lanzado cuando falla la conexión o la carga hacia PostgreSQL."""


def connect_with_retries(db_config: DatabaseConfig) -> psycopg.Connection:
    """Abre una conexión a PostgreSQL con reintentos ante fallos transitorios."""
    if not db_config.password:
        raise LoadError(
            "POSTGRES_PASSWORD no está configurado. Definilo en `.env` o variables de entorno."
        )

    last_error: Exception | None = None
    for attempt in range(1, db_config.max_retries + 1):
        try:
            conn = psycopg.connect(db_config.dsn)
            logger.info(
                "Conexión a PostgreSQL establecida (%s:%s/%s, sslmode=%s).",
                db_config.host,
                db_config.port,
                db_config.dbname,
                db_config.sslmode,
            )
            return conn
        except Exception as exc:
            last_error = exc
            logger.warning(
                "Intento %d/%d fallido al conectar con PostgreSQL (%s:%s/%s): %s",
                attempt,
                db_config.max_retries,
                db_config.host,
                db_config.port,
                db_config.dbname,
                type(exc).__name__,
            )
            if attempt < db_config.max_retries:
                time.sleep(db_config.retry_delay_seconds)

    raise LoadError(
        f"No se pudo conectar a PostgreSQL tras {db_config.max_retries} intentos ({type(last_error).__name__})."
    ) from last_error


def ensure_schema(conn: psycopg.Connection, schema_sql_path: Path) -> None:
    """Ejecuta el DDL de inicialización de forma idempotente."""
    ddl = schema_sql_path.read_text(encoding="utf-8")
    try:
        with conn.cursor() as cur:
            cur.execute(ddl)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        raise LoadError(f"Error aplicando esquema '{schema_sql_path.name}': {exc}") from exc
    logger.info("Esquema verificado/aplicado desde: %s", schema_sql_path.name)


def _dataframe_to_records(df: pd.DataFrame) -> list[tuple]:
    columns = [
        "transaction_id",
        "sale_date",
        "store_id",
        "customer_id",
        "product_id",
        "product_name",
        "category",
        "quantity",
        "unit_price",
        "discount_pct",
        "total_amount",
        "payment_method",
        "source_file",
    ]
    return [
        (
            str(row.transaction_id),
            row.sale_date,
            str(row.store_id),
            str(row.customer_id),
            str(row.product_id),
            str(row.product_name),
            str(row.category),
            int(row.quantity),
            float(row.unit_price),
            float(row.discount_pct),
            float(row.total_amount),
            str(row.payment_method),
            str(row.source_file),
        )
        for row in df[columns].itertuples(index=False)
    ]


def upsert_sales(
    conn: psycopg.Connection, df: pd.DataFrame, batch_size: int = 500
) -> int:
    """Inserta o actualiza ventas en lotes mediante UPSERT idempotente."""
    if df.empty:
        logger.info("No hay registros válidos para cargar en retail.sales.")
        return 0

    records = _dataframe_to_records(df)
    total_loaded = 0

    try:
        with conn.cursor() as cur:
            for start in range(0, len(records), batch_size):
                batch = records[start : start + batch_size]
                cur.executemany(UPSERT_SALES_SQL, batch)
                total_loaded += len(batch)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        raise LoadError(f"Error durante la carga en retail.sales: {exc}") from exc

    logger.info("Carga completada en retail.sales: %d registros procesados (UPSERT).", total_loaded)
    return total_loaded


def record_etl_run(conn: psycopg.Connection, metrics: RunMetrics) -> None:
    """Registra o actualiza las métricas de ejecución en retail.etl_runs."""
    params = (
        metrics.run_id,
        metrics.started_at,
        metrics.finished_at,
        metrics.status,
        metrics.files_processed,
        metrics.rows_read,
        metrics.rows_valid,
        metrics.rows_quarantined,
        metrics.rows_duplicates,
        metrics.rows_loaded,
        metrics.duration_seconds,
        metrics.error_message,
    )
    with conn.cursor() as cur:
        cur.execute(UPSERT_RUN_SQL, params)
    conn.commit()
