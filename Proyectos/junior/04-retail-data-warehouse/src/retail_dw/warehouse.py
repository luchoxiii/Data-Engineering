"""Cargador dimensional en esquema estrella (SQLite local y PostgreSQL) con watermarks."""

from __future__ import annotations

import sqlite3
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from typing import Any, Iterator

import pandas as pd
import psycopg

from retail_dw.config import WarehouseConfig
from retail_dw.logger import get_logger

logger = get_logger(__name__)

MONTH_NAMES: tuple[str, ...] = (
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
)

SQLITE_STAR_SCHEMA_DDL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_date (
    date_sk       INTEGER PRIMARY KEY,
    full_date     TEXT NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL,
    month         INTEGER NOT NULL,
    month_name    TEXT NOT NULL,
    day           INTEGER NOT NULL,
    day_of_week   INTEGER NOT NULL,
    is_weekend    INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_sk    INTEGER PRIMARY KEY AUTOINCREMENT,
    product_id    TEXT NOT NULL UNIQUE,
    product_name  TEXT NOT NULL,
    category      TEXT NOT NULL,
    brand         TEXT NOT NULL,
    unit_cost     REAL CHECK (unit_cost IS NULL OR unit_cost >= 0),
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk   INTEGER PRIMARY KEY AUTOINCREMENT,
    customer_id   TEXT NOT NULL UNIQUE,
    full_name     TEXT NOT NULL,
    email_hash    TEXT NOT NULL,
    segment       TEXT NOT NULL,
    city          TEXT NOT NULL,
    country       TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_store (
    store_sk      INTEGER PRIMARY KEY AUTOINCREMENT,
    store_id      TEXT NOT NULL UNIQUE,
    store_name    TEXT NOT NULL,
    region        TEXT NOT NULL,
    city          TEXT NOT NULL,
    store_type    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_sales (
    sales_sk          INTEGER PRIMARY KEY AUTOINCREMENT,
    sale_id           TEXT NOT NULL UNIQUE,
    date_sk           INTEGER NOT NULL REFERENCES dim_date(date_sk),
    product_sk        INTEGER NOT NULL REFERENCES dim_product(product_sk),
    customer_sk       INTEGER NOT NULL REFERENCES dim_customer(customer_sk),
    store_sk          INTEGER NOT NULL REFERENCES dim_store(store_sk),
    quantity          INTEGER NOT NULL CHECK (quantity > 0),
    unit_price        REAL NOT NULL CHECK (unit_price > 0),
    discount_pct      REAL NOT NULL DEFAULT 0.0 CHECK (discount_pct >= 0 AND discount_pct <= 100),
    gross_amount      REAL NOT NULL CHECK (gross_amount >= 0),
    net_amount        REAL NOT NULL CHECK (net_amount >= 0),
    cost_amount       REAL CHECK (cost_amount IS NULL OR cost_amount >= 0),
    margin_amount     REAL,
    margin_complete   INTEGER NOT NULL DEFAULT 1 CHECK (margin_complete IN (0, 1)),
    source_updated_at TEXT NOT NULL,
    loaded_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_watermarks (
    entity_name     TEXT PRIMARY KEY,
    last_watermark  TEXT NOT NULL,
    last_run_id     TEXT NOT NULL,
    rows_loaded     INTEGER NOT NULL DEFAULT 0,
    updated_at      TEXT NOT NULL
);

CREATE VIEW IF NOT EXISTS vw_sales_bi AS
SELECT
    f.sale_id, d.full_date, d.year, d.quarter, d.month, d.month_name, d.is_weekend,
    p.product_id, p.product_name, p.category, p.brand, p.unit_cost,
    c.customer_id, c.segment AS customer_segment, c.city AS customer_city,
    s.store_id, s.store_name, s.region AS store_region, s.store_type,
    f.quantity, f.unit_price, f.discount_pct,
    f.gross_amount, f.net_amount, f.cost_amount, f.margin_amount, f.margin_complete
FROM fact_sales f
JOIN dim_date     d ON f.date_sk     = d.date_sk
JOIN dim_product  p ON f.product_sk  = p.product_sk
JOIN dim_customer c ON f.customer_sk = c.customer_sk
JOIN dim_store    s ON f.store_sk    = s.store_sk;
"""

# Consultas SQL estáticas por dialecto (sin interpolación dinámica / Bandit B608 clean)
SQL_BY_DIALECT: dict[str, dict[str, str]] = {
    "sqlite": {
        "upsert_product": """
            INSERT INTO dim_product (product_id, product_name, category, brand, unit_cost, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (product_id) DO UPDATE SET
                product_name = EXCLUDED.product_name,
                category     = EXCLUDED.category,
                brand        = EXCLUDED.brand,
                unit_cost    = EXCLUDED.unit_cost,
                updated_at   = EXCLUDED.updated_at
        """,
        "upsert_customer": """
            INSERT INTO dim_customer (customer_id, full_name, email_hash, segment, city, country, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (customer_id) DO UPDATE SET
                full_name  = EXCLUDED.full_name,
                email_hash = EXCLUDED.email_hash,
                segment    = EXCLUDED.segment,
                city       = EXCLUDED.city,
                country    = EXCLUDED.country,
                updated_at = EXCLUDED.updated_at
        """,
        "upsert_store": """
            INSERT INTO dim_store (store_id, store_name, region, city, store_type, updated_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (store_id) DO UPDATE SET
                store_name = EXCLUDED.store_name,
                region     = EXCLUDED.region,
                city       = EXCLUDED.city,
                store_type = EXCLUDED.store_type,
                updated_at = EXCLUDED.updated_at
        """,
        "select_products": "SELECT product_id, product_sk FROM dim_product",
        "select_product_costs": "SELECT product_id, unit_cost FROM dim_product",
        "select_customers": "SELECT customer_id, customer_sk FROM dim_customer",
        "select_stores": "SELECT store_id, store_sk FROM dim_store",
        "upsert_date": """
            INSERT INTO dim_date (date_sk, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (date_sk) DO NOTHING
        """,
        "get_watermark": "SELECT last_watermark FROM etl_watermarks WHERE entity_name = ?",
        "select_existing_sales": "SELECT sale_id, source_updated_at FROM fact_sales",
        "upsert_fact": """
            INSERT INTO fact_sales (
                sale_id, date_sk, product_sk, customer_sk, store_sk,
                quantity, unit_price, discount_pct, gross_amount, net_amount,
                cost_amount, margin_amount, margin_complete, source_updated_at, loaded_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT (sale_id) DO UPDATE SET
                date_sk           = EXCLUDED.date_sk,
                product_sk        = EXCLUDED.product_sk,
                customer_sk       = EXCLUDED.customer_sk,
                store_sk          = EXCLUDED.store_sk,
                quantity          = EXCLUDED.quantity,
                unit_price        = EXCLUDED.unit_price,
                discount_pct      = EXCLUDED.discount_pct,
                gross_amount      = EXCLUDED.gross_amount,
                net_amount        = EXCLUDED.net_amount,
                cost_amount       = EXCLUDED.cost_amount,
                margin_amount     = EXCLUDED.margin_amount,
                margin_complete   = EXCLUDED.margin_complete,
                source_updated_at = EXCLUDED.source_updated_at,
                loaded_at         = EXCLUDED.loaded_at
        """,
        "upsert_watermark": """
            INSERT INTO etl_watermarks (entity_name, last_watermark, last_run_id, rows_loaded, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT (entity_name) DO UPDATE SET
                last_watermark = EXCLUDED.last_watermark,
                last_run_id    = EXCLUDED.last_run_id,
                rows_loaded    = EXCLUDED.rows_loaded,
                updated_at     = EXCLUDED.updated_at
        """,
        "kpi_summary": """
            SELECT
                COUNT(*) AS transactions,
                COALESCE(SUM(quantity), 0) AS total_units,
                ROUND(COALESCE(SUM(net_amount), 0), 2) AS net_revenue,
                ROUND(COALESCE(AVG(net_amount), 0), 2) AS avg_ticket,
                ROUND(COALESCE(SUM(margin_amount), 0), 2) AS total_margin
            FROM vw_sales_bi
        """,
        "kpi_monthly": """
            SELECT year, month, COUNT(*) AS tx, ROUND(SUM(net_amount), 2) AS net_revenue
            FROM vw_sales_bi
            GROUP BY year, month
            ORDER BY year, month
        """,
    },
    "postgres": {
        "upsert_product": """
            INSERT INTO dw.dim_product (product_id, product_name, category, brand, unit_cost, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (product_id) DO UPDATE SET
                product_name = EXCLUDED.product_name,
                category     = EXCLUDED.category,
                brand        = EXCLUDED.brand,
                unit_cost    = EXCLUDED.unit_cost,
                updated_at   = EXCLUDED.updated_at
        """,
        "upsert_customer": """
            INSERT INTO dw.dim_customer (customer_id, full_name, email_hash, segment, city, country, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (customer_id) DO UPDATE SET
                full_name  = EXCLUDED.full_name,
                email_hash = EXCLUDED.email_hash,
                segment    = EXCLUDED.segment,
                city       = EXCLUDED.city,
                country    = EXCLUDED.country,
                updated_at = EXCLUDED.updated_at
        """,
        "upsert_store": """
            INSERT INTO dw.dim_store (store_id, store_name, region, city, store_type, updated_at)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (store_id) DO UPDATE SET
                store_name = EXCLUDED.store_name,
                region     = EXCLUDED.region,
                city       = EXCLUDED.city,
                store_type = EXCLUDED.store_type,
                updated_at = EXCLUDED.updated_at
        """,
        "select_products": "SELECT product_id, product_sk FROM dw.dim_product",
        "select_product_costs": "SELECT product_id, unit_cost FROM dw.dim_product",
        "select_customers": "SELECT customer_id, customer_sk FROM dw.dim_customer",
        "select_stores": "SELECT store_id, store_sk FROM dw.dim_store",
        "upsert_date": """
            INSERT INTO dw.dim_date (date_sk, full_date, year, quarter, month, month_name, day, day_of_week, is_weekend)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (date_sk) DO NOTHING
        """,
        "get_watermark": "SELECT last_watermark FROM dw.etl_watermarks WHERE entity_name = %s",
        "select_existing_sales": "SELECT sale_id, source_updated_at FROM dw.fact_sales",
        "upsert_fact": """
            INSERT INTO dw.fact_sales (
                sale_id, date_sk, product_sk, customer_sk, store_sk,
                quantity, unit_price, discount_pct, gross_amount, net_amount,
                cost_amount, margin_amount, margin_complete, source_updated_at, loaded_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (sale_id) DO UPDATE SET
                date_sk           = EXCLUDED.date_sk,
                product_sk        = EXCLUDED.product_sk,
                customer_sk       = EXCLUDED.customer_sk,
                store_sk          = EXCLUDED.store_sk,
                quantity          = EXCLUDED.quantity,
                unit_price        = EXCLUDED.unit_price,
                discount_pct      = EXCLUDED.discount_pct,
                gross_amount      = EXCLUDED.gross_amount,
                net_amount        = EXCLUDED.net_amount,
                cost_amount       = EXCLUDED.cost_amount,
                margin_amount     = EXCLUDED.margin_amount,
                margin_complete   = EXCLUDED.margin_complete,
                source_updated_at = EXCLUDED.source_updated_at,
                loaded_at         = EXCLUDED.loaded_at
        """,
        "upsert_watermark": """
            INSERT INTO dw.etl_watermarks (entity_name, last_watermark, last_run_id, rows_loaded, updated_at)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (entity_name) DO UPDATE SET
                last_watermark = EXCLUDED.last_watermark,
                last_run_id    = EXCLUDED.last_run_id,
                rows_loaded    = EXCLUDED.rows_loaded,
                updated_at     = EXCLUDED.updated_at
        """,
        "kpi_summary": """
            SELECT
                COUNT(*) AS transactions,
                COALESCE(SUM(quantity), 0) AS total_units,
                ROUND(COALESCE(SUM(net_amount), 0), 2) AS net_revenue,
                ROUND(COALESCE(AVG(net_amount), 0), 2) AS avg_ticket,
                ROUND(COALESCE(SUM(margin_amount), 0), 2) AS total_margin
            FROM dw.vw_sales_bi
        """,
        "kpi_monthly": """
            SELECT year, month, COUNT(*) AS tx, ROUND(SUM(net_amount), 2) AS net_revenue
            FROM dw.vw_sales_bi
            GROUP BY year, month
            ORDER BY year, month
        """,
    },
}


class StarSchemaWarehouse:
    """Administra el modelo dimensional en SQLite local o PostgreSQL con SQL estático parametrizado."""

    def __init__(self, config: WarehouseConfig) -> None:
        self.config = config
        self.is_postgres = config.db_backend == "postgres"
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
            conn.execute("PRAGMA foreign_keys = ON;")
            conn.execute("PRAGMA busy_timeout = 10000;")
            conn.execute("PRAGMA journal_mode = WAL;")
            yield conn

    def init_schema(self) -> None:
        with self._connect() as conn:
            if self.is_postgres:
                ddl1 = (self.config.sql_dir / "01_star_schema_postgres.sql").read_text(encoding="utf-8")
                ddl2 = (self.config.sql_dir / "02_bi_views_and_queries.sql").read_text(encoding="utf-8")
                with conn.cursor() as cur:
                    cur.execute(ddl1)
                    cur.execute(ddl2)
            else:
                conn.executescript(SQLITE_STAR_SCHEMA_DDL)
            conn.commit()
        logger.info("Esquema estrella inicializado (%s).", self.config.db_backend)

    def upsert_dimensions(
        self,
        products_df: pd.DataFrame,
        customers_df: pd.DataFrame,
        stores_df: pd.DataFrame,
    ) -> tuple[dict[str, int], dict[str, int], dict[str, int]]:
        now_utc = datetime.now(timezone.utc).isoformat()

        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.executemany(
                    self.sql["upsert_product"],
                    [
                        (
                            r.product_id,
                            r.product_name,
                            r.category,
                            r.brand,
                            None if pd.isna(r.unit_cost) else float(r.unit_cost),
                            now_utc,
                        )
                        for r in products_df.itertuples(index=False)
                    ],
                )
                cur.executemany(
                    self.sql["upsert_customer"],
                    [
                        (r.customer_id, r.full_name, r.email_hash, r.segment, r.city, r.country, now_utc)
                        for r in customers_df.itertuples(index=False)
                    ],
                )
                cur.executemany(
                    self.sql["upsert_store"],
                    [
                        (r.store_id, r.store_name, r.region, r.city, r.store_type, now_utc)
                        for r in stores_df.itertuples(index=False)
                    ],
                )
                conn.commit()

                cur.execute(self.sql["select_products"])
                prod_map = dict(cur.fetchall())
                cur.execute(self.sql["select_customers"])
                cust_map = dict(cur.fetchall())
                cur.execute(self.sql["select_stores"])
                store_map = dict(cur.fetchall())

        return prod_map, cust_map, store_map

    def get_product_costs(self) -> dict[str, float | None]:
        """Devuelve el mapa completo product_id -> unit_cost desde dim_product preservando None cuando el costo es desconocido."""
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(self.sql["select_product_costs"])
                return {str(pid): (None if cost is None else float(cost)) for pid, cost in cur.fetchall()}

    def _build_date_rows(self, dates: list[date]) -> list[tuple[Any, ...]]:
        rows: list[tuple[Any, ...]] = []
        for d in sorted(set(dates)):
            date_sk = int(d.strftime("%Y%m%d"))
            quarter = (d.month - 1) // 3 + 1
            is_weekend = (d.weekday() >= 5) if self.is_postgres else int(d.weekday() >= 5)
            rows.append(
                (
                    date_sk,
                    d.isoformat(),
                    d.year,
                    quarter,
                    d.month,
                    MONTH_NAMES[d.month - 1],
                    d.day,
                    d.isoweekday(),
                    is_weekend,
                )
            )
        return rows

    def upsert_dates(self, dates: list[date]) -> None:
        if not dates:
            return
        rows = self._build_date_rows(dates)
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.executemany(self.sql["upsert_date"], rows)
            conn.commit()

    def get_watermark(self, entity_name: str = "fact_sales") -> str | None:
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(self.sql["get_watermark"], (entity_name,))
                row = cur.fetchone()
                if not row:
                    return None
                val = row[0]
                return val.isoformat() if hasattr(val, "isoformat") else str(val)

    def get_existing_sales_timestamps(self) -> dict[str, pd.Timestamp]:
        """Devuelve el mapa sale_id -> source_updated_at (UTC) existente en fact_sales para admitir late-arriving data."""
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(self.sql["select_existing_sales"])
                rows = cur.fetchall()
        result: dict[str, pd.Timestamp] = {}
        for sid, ts in rows:
            ts_str = ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
            result[str(sid)] = pd.to_datetime(ts_str, format="ISO8601", utc=True)
        return result

    def load_facts_incremental(
        self,
        valid_df: pd.DataFrame,
        prod_map: dict[str, int],
        cust_map: dict[str, int],
        store_map: dict[str, int],
        run_id: str,
        full_refresh: bool = False,
    ) -> int:
        if valid_df.empty:
            return 0

        existing_wm = self.get_watermark("fact_sales")
        watermark = None if full_refresh else existing_wm
        if watermark:
            wm_ts = pd.to_datetime(watermark, format="ISO8601", utc=True)
            row_ts = pd.to_datetime(valid_df["source_updated_at"], format="ISO8601", utc=True)
            existing_sales = self.get_existing_sales_timestamps()

            # Carga registros posteriores al watermark, ventas tardías (late-arriving) aún no existentes
            # en fact_sales, y actualizaciones tardías cuyo source_updated_at supera el ya persistido.
            keep_mask: list[bool] = []
            late_arrivals = 0
            for sid, ts in zip(valid_df["sale_id"].astype(str), row_ts):
                if ts > wm_ts:
                    keep_mask.append(True)
                    continue
                prev_ts = existing_sales.get(sid)
                if prev_ts is None or ts > prev_ts:
                    keep_mask.append(True)
                    late_arrivals += 1
                else:
                    keep_mask.append(False)

            to_load = valid_df.loc[keep_mask].copy()
            if late_arrivals:
                logger.info(
                    "Detectados %d registros tardíos (late-arriving / correcciones) con timestamp <= watermark (%s); se incorporan idempotentemente.",
                    late_arrivals,
                    watermark,
                )
        else:
            to_load = valid_df.copy()

        if to_load.empty:
            logger.info("Carga incremental sin nuevos registros posteriores al watermark (%s).", watermark)
            return 0

        now_utc = datetime.now(timezone.utc).isoformat()
        batch_max_ts = pd.to_datetime(to_load["source_updated_at"], format="ISO8601", utc=True).max()
        # Nunca retroceder el watermark si se hace --full-refresh o llega un lote tardío más antiguo; preservar microsegundos
        if existing_wm:
            existing_wm_ts = pd.to_datetime(existing_wm, format="ISO8601", utc=True)
            effective_wm = max(existing_wm_ts, batch_max_ts).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        else:
            effective_wm = batch_max_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

        date_rows = self._build_date_rows(list(to_load["sale_date"]))
        records = [
            (
                str(r.sale_id),
                int(r.date_sk),
                int(prod_map[r.product_id]),
                int(cust_map[r.customer_id]),
                int(store_map[r.store_id]),
                int(r.quantity),
                float(r.unit_price),
                float(r.discount_pct),
                float(r.gross_amount),
                float(r.net_amount),
                None if pd.isna(r.cost_amount) else float(r.cost_amount),
                None if pd.isna(r.margin_amount) else float(r.margin_amount),
                bool(r.margin_complete) if self.is_postgres else int(bool(r.margin_complete)),
                str(r.source_updated_at),
                now_utc,
            )
            for r in to_load.itertuples(index=False)
        ]

        # Transacción atómica única: dim_date + fact_sales + etl_watermarks
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.executemany(self.sql["upsert_date"], date_rows)
                cur.executemany(self.sql["upsert_fact"], records)
                cur.execute(self.sql["upsert_watermark"], ("fact_sales", effective_wm, run_id, len(records), now_utc))
            conn.commit()

        logger.info("Carga incremental completada: %d hechos cargados | nuevo watermark=%s", len(records), effective_wm)
        return len(records)

    def get_kpi_summary(self) -> dict[str, Any]:
        with self._connect() as conn:
            with closing(conn.cursor()) as cur:
                cur.execute(self.sql["kpi_summary"])
                tx, units, rev, ticket, margin = cur.fetchone()
                cur.execute(self.sql["kpi_monthly"])
                monthly = [
                    {"year": y, "month": m, "transactions": c, "net_revenue": float(r)}
                    for y, m, c, r in cur.fetchall()
                ]
        return {
            "transactions": int(tx),
            "total_units": int(units),
            "net_revenue": float(rev),
            "avg_ticket": float(ticket),
            "total_margin": float(margin),
            "monthly_trend": monthly,
        }
