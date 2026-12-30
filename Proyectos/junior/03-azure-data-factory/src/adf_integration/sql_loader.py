"""Carga SQL parametrizada e idempotente (staging -> MERGE curated + tabla de auditoría)."""

from __future__ import annotations

import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterator

import pandas as pd

from adf_integration.logger import get_logger

logger = get_logger(__name__)

INIT_SQLITE_DDL = """
CREATE TABLE IF NOT EXISTS stg_sales (
    sale_id          TEXT NOT NULL,
    sale_date        TEXT NOT NULL,
    region           TEXT NOT NULL,
    store_code       TEXT NOT NULL,
    product_sku      TEXT NOT NULL,
    quantity         INTEGER NOT NULL,
    unit_price       REAL NOT NULL,
    total_amount     REAL NOT NULL,
    processing_date  TEXT NOT NULL,
    source_path      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS sales_curated (
    sale_id          TEXT PRIMARY KEY,
    sale_date        TEXT NOT NULL,
    region           TEXT NOT NULL,
    store_code       TEXT NOT NULL,
    product_sku      TEXT NOT NULL,
    quantity         INTEGER NOT NULL CHECK (quantity > 0),
    unit_price       REAL NOT NULL CHECK (unit_price > 0),
    total_amount     REAL NOT NULL CHECK (total_amount >= 0),
    processing_date  TEXT NOT NULL,
    source_path      TEXT NOT NULL,
    updated_at_utc   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id           TEXT PRIMARY KEY,
    pipeline_name    TEXT NOT NULL,
    processing_date  TEXT NOT NULL,
    source_path      TEXT NOT NULL,
    status           TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    rows_read        INTEGER NOT NULL DEFAULT 0,
    rows_loaded      INTEGER NOT NULL DEFAULT 0,
    rows_quarantined INTEGER NOT NULL DEFAULT 0,
    started_at_utc   TEXT NOT NULL,
    finished_at_utc  TEXT,
    error_message    TEXT
);
"""


@dataclass
class PipelineRunRecord:
    run_id: str
    pipeline_name: str
    processing_date: str
    source_path: str
    status: str
    rows_read: int = 0
    rows_loaded: int = 0
    rows_quarantined: int = 0
    started_at_utc: str = ""
    finished_at_utc: str | None = None
    error_message: str | None = None


class LocalSQLLoader:
    """Emula Azure SQL (`stg_sales` -> `MERGE` a `sales_curated` + `pipeline_runs`) en SQLite."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path.resolve()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as conn:
            conn.executescript(INIT_SQLITE_DDL)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.db_path)) as conn:
            yield conn

    def load_and_merge(self, valid_df: pd.DataFrame, processing_date: str) -> int:
        """Replica CopyAdlsToSqlStaging + usp_merge_sales_from_staging con SQL parametrizado."""
        now_utc = datetime.now(timezone.utc).isoformat()
        records = [
            (
                str(r.sale_id),
                str(r.sale_date),
                str(r.region),
                str(r.store_code),
                str(r.product_sku),
                int(r.quantity),
                float(r.unit_price),
                float(r.total_amount),
                str(r.processing_date),
                str(r.source_path),
            )
            for r in valid_df.itertuples(index=False)
        ]

        with self._connect() as conn:
            conn.execute("DELETE FROM stg_sales WHERE processing_date = ?", (processing_date,))
            conn.executemany(
                """
                INSERT INTO stg_sales (
                    sale_id, sale_date, region, store_code, product_sku,
                    quantity, unit_price, total_amount, processing_date, source_path
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                records,
            )
            cur = conn.execute(
                """
                INSERT INTO sales_curated (
                    sale_id, sale_date, region, store_code, product_sku,
                    quantity, unit_price, total_amount, processing_date, source_path, updated_at_utc
                )
                SELECT
                    sale_id, sale_date, region, store_code, product_sku,
                    quantity, unit_price, total_amount, processing_date, source_path, ?
                FROM stg_sales
                WHERE processing_date = ?
                ON CONFLICT(sale_id) DO UPDATE SET
                    sale_date       = excluded.sale_date,
                    region          = excluded.region,
                    store_code      = excluded.store_code,
                    product_sku     = excluded.product_sku,
                    quantity        = excluded.quantity,
                    unit_price      = excluded.unit_price,
                    total_amount    = excluded.total_amount,
                    processing_date = excluded.processing_date,
                    source_path     = excluded.source_path,
                    updated_at_utc  = excluded.updated_at_utc
                WHERE excluded.processing_date > sales_curated.processing_date
                   OR (
                       excluded.processing_date = sales_curated.processing_date
                       AND excluded.sale_date >= sales_curated.sale_date
                   )
                """,
                (now_utc, processing_date),
            )
            applied = cur.rowcount if cur.rowcount is not None and cur.rowcount >= 0 else len(records)
            conn.commit()

        logger.info("Staging + MERGE idempotente completado en SQL: %d registros aplicados.", applied)
        return applied

    def record_run(self, rec: PipelineRunRecord) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO pipeline_runs (
                    run_id, pipeline_name, processing_date, source_path, status,
                    rows_read, rows_loaded, rows_quarantined, started_at_utc, finished_at_utc, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(run_id) DO UPDATE SET
                    status           = excluded.status,
                    rows_read        = excluded.rows_read,
                    rows_loaded      = excluded.rows_loaded,
                    rows_quarantined = excluded.rows_quarantined,
                    finished_at_utc  = excluded.finished_at_utc,
                    error_message    = excluded.error_message
                """,
                (
                    rec.run_id,
                    rec.pipeline_name,
                    rec.processing_date,
                    rec.source_path,
                    rec.status,
                    rec.rows_read,
                    rec.rows_loaded,
                    rec.rows_quarantined,
                    rec.started_at_utc,
                    rec.finished_at_utc,
                    rec.error_message,
                ),
            )
            conn.commit()
