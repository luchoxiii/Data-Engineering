"""Motor analítico local (SQLite + PyArrow Parquet) que replica el DAG dbt BigQuery sin costo GCP."""

from __future__ import annotations

import csv
import math
import sqlite3
import uuid
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .config import WarehouseConfig
from .logger import get_logger
from .sanitize import (
    check_file_size,
    hash_pii_email,
    mask_email_for_quarantine,
    safe_subpath,
    sanitize_csv_value,
    surrogate_key,
    validate_run_id,
)

logger = get_logger(__name__)

VALID_CHANNELS = frozenset({"web", "mobile", "store"})
VALID_STATUSES = frozenset({"completed", "pending", "cancelled"})
INT64_MIN = -(2**63)
INT64_MAX = (2**63) - 1

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_sk TEXT PRIMARY KEY,
    customer_id TEXT UNIQUE NOT NULL,
    full_name TEXT NOT NULL,
    email_hash TEXT NOT NULL,
    country TEXT NOT NULL,
    segment TEXT NOT NULL,
    signup_date TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_products (
    product_sk TEXT PRIMARY KEY,
    product_id TEXT UNIQUE NOT NULL,
    product_name TEXT NOT NULL,
    category TEXT NOT NULL,
    brand TEXT NOT NULL,
    unit_cost REAL NOT NULL,
    list_price REAL NOT NULL,
    list_margin_pct REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS fct_orders (
    order_sk TEXT PRIMARY KEY,
    order_id TEXT UNIQUE NOT NULL,
    order_date TEXT NOT NULL,
    customer_sk TEXT NOT NULL,
    product_sk TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    country TEXT NOT NULL,
    segment TEXT NOT NULL,
    category TEXT NOT NULL,
    brand TEXT NOT NULL,
    channel TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_pct REAL NOT NULL,
    gross_amount REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    cogs_amount REAL NOT NULL,
    gross_margin REAL NOT NULL,
    margin_pct REAL NOT NULL,
    updated_at TEXT NOT NULL,
    FOREIGN KEY (customer_sk) REFERENCES dim_customers(customer_sk),
    FOREIGN KEY (product_sk) REFERENCES dim_products(product_sk)
);

CREATE TABLE IF NOT EXISTS mart_daily_kpis (
    daily_kpi_sk TEXT PRIMARY KEY,
    order_date TEXT NOT NULL,
    channel TEXT NOT NULL,
    category TEXT NOT NULL,
    country TEXT NOT NULL,
    total_orders INTEGER NOT NULL,
    completed_orders INTEGER NOT NULL,
    cancelled_orders INTEGER NOT NULL,
    completed_units INTEGER NOT NULL,
    completed_revenue REAL NOT NULL,
    completed_cogs REAL NOT NULL,
    completed_margin REAL NOT NULL,
    margin_pct REAL NOT NULL,
    avg_order_value REAL NOT NULL,
    UNIQUE (order_date, channel, category, country)
);

CREATE TABLE IF NOT EXISTS mart_customer_ltv (
    customer_sk TEXT PRIMARY KEY,
    customer_id TEXT UNIQUE NOT NULL,
    full_name TEXT NOT NULL,
    country TEXT NOT NULL,
    segment TEXT NOT NULL,
    signup_date TEXT NOT NULL,
    completed_orders INTEGER NOT NULL,
    first_order_date TEXT,
    last_order_date TEXT,
    lifetime_revenue REAL NOT NULL,
    lifetime_margin REAL NOT NULL,
    avg_ticket REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS etl_watermarks (
    model_name TEXT PRIMARY KEY,
    last_updated_at TEXT NOT NULL,
    last_run_id TEXT NOT NULL,
    updated_utc TEXT NOT NULL
);
"""

PARQUET_FCT_SCHEMA = pa.schema(
    [
        ("order_sk", pa.string()),
        ("order_id", pa.string()),
        ("order_date", pa.string()),
        ("customer_id", pa.string()),
        ("product_id", pa.string()),
        ("country", pa.string()),
        ("segment", pa.string()),
        ("category", pa.string()),
        ("brand", pa.string()),
        ("channel", pa.string()),
        ("status", pa.string()),
        ("quantity", pa.int64()),
        ("net_amount", pa.float64()),
        ("cogs_amount", pa.float64()),
        ("gross_margin", pa.float64()),
        ("updated_at", pa.string()),
    ]
)


@dataclass(frozen=True)
class WarehouseRunSummary:
    run_id: str
    customers_loaded: int
    products_loaded: int
    orders_read: int
    orders_valid: int
    orders_quarantined: int
    orders_duplicates_removed: int
    orders_upserted: int
    watermark_after: str
    mart_daily_rows: int
    mart_ltv_rows: int
    completed_revenue: float
    completed_margin: float
    parquet_files_written: int
    reconciliation_ok: bool


def _surrogate_key(*parts: object) -> str:
    return surrogate_key(*parts)


def _is_valid_iso_date(value: str) -> bool:
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except ValueError:
        return False


def _parse_utc_ts(value: str) -> datetime | None:
    """Parsea un timestamp ISO-8601 y lo normaliza a UTC para comparaciones cronológicas exactas."""
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _format_utc_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _is_valid_iso_ts(value: str) -> bool:
    return _parse_utc_ts(value) is not None


def _parse_finite_float(raw: Any) -> float | None:
    if raw is None or isinstance(raw, bool) or (isinstance(raw, float) and math.isnan(raw)):
        return None
    try:
        val = float(str(raw).strip())
    except ValueError:
        return None
    return val if math.isfinite(val) else None


def _parse_int64(raw: Any) -> int | None:
    """Parsea un entero exacto de 64 bits sin pasar por `float` (preserva precisión > 2**53)."""
    if raw is None or isinstance(raw, bool):
        return None
    if isinstance(raw, int):
        return raw if INT64_MIN <= raw <= INT64_MAX else None
    if isinstance(raw, float):
        if not math.isfinite(raw) or not raw.is_integer():
            return None
        val = int(raw)
        return val if INT64_MIN <= val <= INT64_MAX else None
    if isinstance(raw, Decimal):
        if not raw.is_finite():
            return None
        if raw != 0 and raw.adjusted() > 19:
            return None
        if raw != raw.to_integral_value():
            return None
        val = int(raw)
        return val if INT64_MIN <= val <= INT64_MAX else None

    text = str(raw).strip()
    if not text or "_" in text:
        return None

    sign_stripped = text[1:] if text[0] in "+-" else text
    if sign_stripped.isdigit():
        val = int(text)
        return val if INT64_MIN <= val <= INT64_MAX else None

    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    if not dec.is_finite():
        return None
    if dec != 0 and dec.adjusted() > 19:
        return None
    if dec != dec.to_integral_value():
        return None
    val = int(dec)
    return val if INT64_MIN <= val <= INT64_MAX else None


def _parse_positive_int(raw: Any) -> int | None:
    val = _parse_int64(raw)
    if val is None or val <= 0:
        return None
    return val


def _save_quarantine(rows: list[dict[str, Any]], quarantine_dir: Path, run_id: str) -> Path:
    safe_id = validate_run_id(run_id)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = (quarantine_dir / f"orders_quarantine_{safe_id}.csv").resolve()
    if not out_path.is_relative_to(quarantine_dir.resolve()):
        raise ValueError("Path Traversal detectado en ruta de cuarentena.")

    fieldnames = list(rows[0].keys())
    seen: set[tuple[tuple[str, str], ...]] = set()
    unique_rows: list[dict[str, Any]] = []
    for row in rows:
        key = tuple((k, str(row.get(k, ""))) for k in fieldnames)
        if key not in seen:
            seen.add(key)
            unique_rows.append(row)

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for row in unique_rows:
            sanitized = {k: sanitize_csv_value(v) for k, v in row.items()}
            writer.writerow(sanitized)
    return out_path


def _read_csv_checked(csv_path: Path) -> pd.DataFrame:
    """Lee CSV con UTF-8 BOM rechazando encabezados duplicados antes de Pandas."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        raw_header = next(csv.reader(fh), None)
    if not raw_header:
        raise ValueError(f"Archivo CSV vacío sin encabezados: {csv_path.name}")
    normalized = [c.strip().lower() for c in raw_header]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas CSV duplicadas en '{csv_path.name}': {dups}")
    df = pd.read_csv(csv_path, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    df.columns = normalized
    return df


def _load_dimensions(
    conn: sqlite3.Connection, source_dir: Path, max_mb: int
) -> tuple[dict[str, dict[str, Any]], dict[str, dict[str, Any]]]:
    cust_path = source_dir / "customers.csv"
    prod_path = source_dir / "products.csv"
    check_file_size(cust_path, max_mb)
    check_file_size(prod_path, max_mb)

    df_c = _read_csv_checked(cust_path)
    required_c = {"customer_id", "full_name", "email", "country", "segment", "signup_date"}
    if not required_c.issubset(df_c.columns):
        raise ValueError(f"customers.csv sin columnas requeridas: {sorted(required_c - set(df_c.columns))}")

    customers: dict[str, dict[str, Any]] = {}
    skipped_customers = 0
    for rec in df_c.to_dict("records"):
        cid = str(rec["customer_id"]).strip().upper()
        email_val = str(rec["email"]).strip().lower()
        signup = str(rec["signup_date"]).strip()
        if not cid or len(cid) > 64 or not _is_valid_iso_date(signup) or "@" not in email_val:
            skipped_customers += 1
            continue
        row = {
            "customer_sk": _surrogate_key(cid),
            "customer_id": cid,
            "full_name": str(rec["full_name"]).strip()[:120] or "Unknown",
            "email_hash": hash_pii_email(email_val),
            "country": (str(rec["country"]).strip().upper()[:10] or "UNKNOWN"),
            "segment": (str(rec["segment"]).strip()[:40] or "Consumer"),
            "signup_date": signup,
        }
        customers[cid] = row
    if skipped_customers:
        logger.warning("Clientes inválidos descartados en staging: %d", skipped_customers)

    conn.executemany(
        """
        INSERT INTO dim_customers (
            customer_sk, customer_id, full_name, email_hash, country, segment, signup_date
        ) VALUES (
            :customer_sk, :customer_id, :full_name, :email_hash, :country, :segment, :signup_date
        )
        ON CONFLICT(customer_id) DO UPDATE SET
            full_name = excluded.full_name,
            email_hash = excluded.email_hash,
            country = excluded.country,
            segment = excluded.segment,
            signup_date = excluded.signup_date
        """,
        list(customers.values()),
    )

    df_p = _read_csv_checked(prod_path)
    required_p = {"product_id", "product_name", "category", "brand", "unit_cost", "list_price"}
    if not required_p.issubset(df_p.columns):
        raise ValueError(f"products.csv sin columnas requeridas: {sorted(required_p - set(df_p.columns))}")

    products: dict[str, dict[str, Any]] = {}
    skipped_products = 0
    for rec in df_p.to_dict("records"):
        pid = str(rec["product_id"]).strip().upper()
        cost = _parse_finite_float(rec["unit_cost"])
        price = _parse_finite_float(rec["list_price"])
        if not pid or len(pid) > 64 or cost is None or price is None or cost <= 0 or price < cost:
            skipped_products += 1
            continue
        row = {
            "product_sk": _surrogate_key(pid),
            "product_id": pid,
            "product_name": str(rec["product_name"]).strip()[:120] or "Unnamed",
            "category": str(rec["category"]).strip()[:60] or "Uncategorized",
            "brand": str(rec["brand"]).strip()[:60] or "Generic",
            "unit_cost": round(cost, 2),
            "list_price": round(price, 2),
            "list_margin_pct": round(((price - cost) / price) * 100.0, 2) if price > 0 else 0.0,
        }
        products[pid] = row
    if skipped_products:
        logger.warning("Productos inválidos descartados en staging: %d", skipped_products)

    conn.executemany(
        """
        INSERT INTO dim_products (
            product_sk, product_id, product_name, category, brand, unit_cost, list_price, list_margin_pct
        ) VALUES (
            :product_sk, :product_id, :product_name, :category, :brand, :unit_cost, :list_price, :list_margin_pct
        )
        ON CONFLICT(product_id) DO UPDATE SET
            product_name = excluded.product_name,
            category = excluded.category,
            brand = excluded.brand,
            unit_cost = excluded.unit_cost,
            list_price = excluded.list_price,
            list_margin_pct = excluded.list_margin_pct
        """,
        list(products.values()),
    )
    return customers, products


def _rebuild_marts(conn: sqlite3.Connection) -> tuple[int, int, float, float, bool]:
    conn.execute("DELETE FROM mart_daily_kpis")
    agg_rows = conn.execute(
        """
        SELECT
            order_date,
            channel,
            category,
            country,
            COUNT(1) AS total_orders,
            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_orders,
            SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_orders,
            SUM(CASE WHEN status = 'completed' THEN quantity ELSE 0 END) AS completed_units,
            ROUND(SUM(CASE WHEN status = 'completed' THEN net_amount ELSE 0.0 END), 2) AS completed_revenue,
            ROUND(SUM(CASE WHEN status = 'completed' THEN cogs_amount ELSE 0.0 END), 2) AS completed_cogs,
            ROUND(SUM(CASE WHEN status = 'completed' THEN gross_margin ELSE 0.0 END), 2) AS completed_margin
        FROM fct_orders
        GROUP BY order_date, channel, category, country
        """
    ).fetchall()
    daily_payload = []
    for row in agg_rows:
        odate, channel, category, country = row[0], row[1], row[2], row[3]
        comp_orders = int(row[5])
        comp_rev = float(row[8])
        comp_margin = float(row[10])
        margin_pct = round((comp_margin / comp_rev) * 100.0, 2) if comp_rev > 0 else 0.0
        aov = round(comp_rev / comp_orders, 2) if comp_orders > 0 else 0.0
        daily_payload.append(
            (
                _surrogate_key(odate, channel, category, country),
                odate,
                channel,
                category,
                country,
                int(row[4]),
                comp_orders,
                int(row[6]),
                int(row[7]),
                comp_rev,
                float(row[9]),
                comp_margin,
                margin_pct,
                aov,
            )
        )
    conn.executemany(
        """
        INSERT INTO mart_daily_kpis (
            daily_kpi_sk, order_date, channel, category, country,
            total_orders, completed_orders, cancelled_orders, completed_units,
            completed_revenue, completed_cogs, completed_margin, margin_pct, avg_order_value
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        daily_payload,
    )

    conn.execute("DELETE FROM mart_customer_ltv")
    conn.execute(
        """
        INSERT INTO mart_customer_ltv (
            customer_sk, customer_id, full_name, country, segment, signup_date,
            completed_orders, first_order_date, last_order_date,
            lifetime_revenue, lifetime_margin, avg_ticket
        )
        SELECT
            c.customer_sk,
            c.customer_id,
            c.full_name,
            c.country,
            c.segment,
            c.signup_date,
            COALESCE(a.completed_orders, 0),
            a.first_order_date,
            a.last_order_date,
            COALESCE(a.lifetime_revenue, 0.0),
            COALESCE(a.lifetime_margin, 0.0),
            COALESCE(a.avg_ticket, 0.0)
        FROM dim_customers AS c
        LEFT JOIN (
            SELECT
                customer_id,
                COUNT(1) AS completed_orders,
                MIN(order_date) AS first_order_date,
                MAX(order_date) AS last_order_date,
                ROUND(SUM(net_amount), 2) AS lifetime_revenue,
                ROUND(SUM(gross_margin), 2) AS lifetime_margin,
                ROUND(AVG(net_amount), 2) AS avg_ticket
            FROM fct_orders
            WHERE status = 'completed'
            GROUP BY customer_id
        ) AS a
            ON c.customer_id = a.customer_id
        """
    )

    daily_rows = conn.execute("SELECT COUNT(1) FROM mart_daily_kpis").fetchone()[0]
    ltv_rows = conn.execute("SELECT COUNT(1) FROM mart_customer_ltv").fetchone()[0]
    fact_rev = float(
        conn.execute(
            "SELECT ROUND(COALESCE(SUM(net_amount), 0.0), 2) FROM fct_orders WHERE status = 'completed'"
        ).fetchone()[0]
    )
    mart_rev, mart_margin = conn.execute(
        "SELECT ROUND(COALESCE(SUM(completed_revenue), 0.0), 2), ROUND(COALESCE(SUM(completed_margin), 0.0), 2) FROM mart_daily_kpis"
    ).fetchone()
    ltv_rev = float(
        conn.execute(
            "SELECT ROUND(COALESCE(SUM(lifetime_revenue), 0.0), 2) FROM mart_customer_ltv"
        ).fetchone()[0]
    )
    reconciliation_ok = abs(fact_rev - float(mart_rev)) <= 0.01 and abs(fact_rev - ltv_rev) <= 0.01
    return int(daily_rows), int(ltv_rows), float(mart_rev), float(mart_margin), reconciliation_ok


def _export_partitioned_parquet(conn: sqlite3.Connection, parquet_root: Path) -> int:
    rows = conn.execute(
        """
        SELECT
            order_sk, order_id, order_date, customer_id, product_id,
            country, segment, category, brand, channel, status,
            quantity, net_amount, cogs_amount, gross_margin, updated_at
        FROM fct_orders
        ORDER BY order_date, order_id
        """
    ).fetchall()
    if not rows:
        return 0

    cols = [field.name for field in PARQUET_FCT_SCHEMA]
    df = pd.DataFrame(rows, columns=cols)
    df["order_year"] = df["order_date"].str.slice(0, 4)
    df["order_month"] = df["order_date"].str.slice(5, 7)

    parquet_root.mkdir(parents=True, exist_ok=True)
    written = 0
    for (year_val, month_val), grp in df.groupby(["order_year", "order_month"], sort=True):
        part_dir = safe_subpath(
            parquet_root,
            "fct_orders",
            f"order_year={year_val}",
            f"order_month={month_val}",
            allow_hive=True,
        )
        part_dir.mkdir(parents=True, exist_ok=True)
        out_file = part_dir / "part-00000.parquet"
        table = pa.Table.from_pandas(grp[cols], schema=PARQUET_FCT_SCHEMA, preserve_index=False)
        pq.write_table(table, out_file, compression="snappy")
        written += 1
    return written


def run_local_warehouse(
    config: WarehouseConfig,
    batch_files: list[Path] | None = None,
) -> WarehouseRunSummary:
    """Ejecuta el flujo completo Staging -> Intermediate -> Marts (incremental MERGE) en local."""
    if config.execution_mode != "local":
        raise RuntimeError(
            "EXECUTION_MODE='bigquery' requiere ejecutar contra GCP con `dbt run --profiles-dir dbt` "
            "(ver sección 'Despliegue y carga en la nube' en README.md). No se permite fallback silencioso a SQLite."
        )

    run_id = str(uuid.uuid4())
    config.warehouse_db_path.parent.mkdir(parents=True, exist_ok=True)

    if batch_files is None:
        discovered = sorted(config.source_data_dir.glob("orders_batch_*.csv"))
        if not discovered:
            raise FileNotFoundError(f"No se encontraron lotes orders_batch_*.csv en {config.source_data_dir}")
        target_batches = discovered
    else:
        target_batches = batch_files

    for bf in target_batches:
        check_file_size(bf, config.max_input_file_mb)

    with closing(sqlite3.connect(config.warehouse_db_path, timeout=30.0)) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.execute("PRAGMA foreign_keys = ON;")
        conn.executescript(SCHEMA_SQL)

        customers, products = _load_dimensions(conn, config.source_data_dir, config.max_input_file_mb)

        wm_row = conn.execute(
            "SELECT last_updated_at FROM etl_watermarks WHERE model_name = 'fct_orders'"
        ).fetchone()
        current_watermark_dt = (
            _parse_utc_ts(wm_row[0]) if wm_row else None
        ) or datetime(1970, 1, 1, tzinfo=timezone.utc)
        current_watermark = _format_utc_ts(current_watermark_dt)
        existing_orders: dict[str, datetime] = {
            str(r[0]): (_parse_utc_ts(str(r[1])) or datetime(1970, 1, 1, tzinfo=timezone.utc))
            for r in conn.execute("SELECT order_id, updated_at FROM fct_orders").fetchall()
        }

        frames: list[pd.DataFrame] = []
        for bf in target_batches:
            frames.append(_read_csv_checked(bf))
        raw_orders = pd.concat(frames, ignore_index=True)

        required_o = {
            "order_id",
            "order_date",
            "customer_id",
            "product_id",
            "channel",
            "status",
            "quantity",
            "unit_price",
            "discount_pct",
            "updated_at",
        }
        if not required_o.issubset(raw_orders.columns):
            raise ValueError(
                f"CSV de pedidos sin columnas requeridas: {sorted(required_o - set(raw_orders.columns))}"
            )

        valid_by_id: dict[str, dict[str, Any]] = {}
        quarantined: list[dict[str, Any]] = []
        duplicates = 0

        for rec in raw_orders.to_dict("records"):
            reasons: list[str] = []
            oid = str(rec["order_id"]).strip().upper()
            odate = str(rec["order_date"]).strip()
            cid = str(rec["customer_id"]).strip().upper()
            pid = str(rec["product_id"]).strip().upper()
            channel = str(rec["channel"]).strip().lower()
            status = str(rec["status"]).strip().lower()
            qty = _parse_positive_int(rec["quantity"])
            uprice = _parse_finite_float(rec["unit_price"])
            disc = _parse_finite_float(rec["discount_pct"]) if str(rec["discount_pct"]).strip() != "" else 0.0
            updated_at = str(rec["updated_at"]).strip()

            if not oid or len(oid) > 64:
                reasons.append("invalid_order_id")
            if not _is_valid_iso_date(odate):
                reasons.append("invalid_order_date")
            if cid not in customers:
                reasons.append("unknown_customer_id")
            if pid not in products:
                reasons.append("unknown_product_id")
            if channel not in VALID_CHANNELS:
                reasons.append("invalid_channel")
            if status not in VALID_STATUSES:
                reasons.append("invalid_status")
            if qty is None:
                reasons.append("invalid_quantity")
            if uprice is None or uprice <= 0:
                reasons.append("invalid_unit_price")
            if disc is None or disc < 0.0 or disc > 100.0:
                reasons.append("invalid_discount_pct")
            parsed_ts = _parse_utc_ts(updated_at)
            if parsed_ts is None:
                reasons.append("invalid_updated_at")

            if reasons:
                q_row = dict(rec)
                if "email" in q_row:
                    q_row["email"] = mask_email_for_quarantine(q_row["email"])
                q_row["rejection_reason"] = ";".join(reasons)
                quarantined.append(q_row)
                continue

            canonical_ts = _format_utc_ts(parsed_ts)  # type: ignore[arg-type]
            cust = customers[cid]
            prod = products[pid]
            gross = round(qty * uprice, 2)  # type: ignore[operator]
            disc_amt = round(gross * (disc / 100.0), 2)  # type: ignore[operator]
            net = round(gross - disc_amt, 2)
            cogs = round(qty * prod["unit_cost"], 2)  # type: ignore[operator]
            margin = round(net - cogs, 2)
            margin_pct = round((margin / net) * 100.0, 2) if net > 0 else 0.0

            enriched = {
                "order_sk": _surrogate_key(oid),
                "order_id": oid,
                "order_date": odate,
                "customer_sk": cust["customer_sk"],
                "product_sk": prod["product_sk"],
                "customer_id": cid,
                "product_id": pid,
                "country": cust["country"],
                "segment": cust["segment"],
                "category": prod["category"],
                "brand": prod["brand"],
                "channel": channel,
                "status": status,
                "quantity": qty,
                "unit_price": round(uprice, 2),  # type: ignore[arg-type]
                "discount_pct": round(disc, 2),  # type: ignore[arg-type]
                "gross_amount": gross,
                "discount_amount": disc_amt,
                "net_amount": net,
                "cogs_amount": cogs,
                "gross_margin": margin,
                "margin_pct": margin_pct,
                "updated_at": canonical_ts,
                "_updated_dt": parsed_ts,
            }

            if oid in valid_by_id:
                duplicates += 1
                if parsed_ts >= valid_by_id[oid]["_updated_dt"]:  # type: ignore[operator]
                    valid_by_id[oid] = enriched
            else:
                valid_by_id[oid] = enriched

        if quarantined:
            q_file = _save_quarantine(quarantined, config.quarantine_dir, run_id)
            logger.warning("Registros inválidos enviados a cuarentena (%d): %s", len(quarantined), q_file)

        incremental_rows = []
        for row in valid_by_id.values():
            row_dt = row["_updated_dt"]
            prev_dt = existing_orders.get(row["order_id"])
            if row_dt > current_watermark_dt or prev_dt is None or row_dt > prev_dt:
                incremental_rows.append(row)

        if incremental_rows:
            conn.executemany(
                """
                INSERT INTO fct_orders (
                    order_sk, order_id, order_date, customer_sk, product_sk,
                    customer_id, product_id, country, segment, category, brand,
                    channel, status, quantity, unit_price, discount_pct,
                    gross_amount, discount_amount, net_amount, cogs_amount,
                    gross_margin, margin_pct, updated_at
                ) VALUES (
                    :order_sk, :order_id, :order_date, :customer_sk, :product_sk,
                    :customer_id, :product_id, :country, :segment, :category, :brand,
                    :channel, :status, :quantity, :unit_price, :discount_pct,
                    :gross_amount, :discount_amount, :net_amount, :cogs_amount,
                    :gross_margin, :margin_pct, :updated_at
                )
                ON CONFLICT(order_id) DO UPDATE SET
                    order_date = excluded.order_date,
                    customer_sk = excluded.customer_sk,
                    product_sk = excluded.product_sk,
                    customer_id = excluded.customer_id,
                    product_id = excluded.product_id,
                    country = excluded.country,
                    segment = excluded.segment,
                    category = excluded.category,
                    brand = excluded.brand,
                    channel = excluded.channel,
                    status = excluded.status,
                    quantity = excluded.quantity,
                    unit_price = excluded.unit_price,
                    discount_pct = excluded.discount_pct,
                    gross_amount = excluded.gross_amount,
                    discount_amount = excluded.discount_amount,
                    net_amount = excluded.net_amount,
                    cogs_amount = excluded.cogs_amount,
                    gross_margin = excluded.gross_margin,
                    margin_pct = excluded.margin_pct,
                    updated_at = excluded.updated_at
                """,
                incremental_rows,
            )
            max_row_dt = max(r["_updated_dt"] for r in incremental_rows)
            new_watermark = _format_utc_ts(max(current_watermark_dt, max_row_dt))
            conn.execute(
                """
                INSERT INTO etl_watermarks (model_name, last_updated_at, last_run_id, updated_utc)
                VALUES ('fct_orders', ?, ?, ?)
                ON CONFLICT(model_name) DO UPDATE SET
                    last_updated_at = excluded.last_updated_at,
                    last_run_id = excluded.last_run_id,
                    updated_utc = excluded.updated_utc
                """,
                (new_watermark, run_id, datetime.now(timezone.utc).isoformat()),
            )
        else:
            new_watermark = current_watermark

        daily_rows, ltv_rows, comp_rev, comp_margin, recon_ok = _rebuild_marts(conn)
        conn.commit()
        pq_written = _export_partitioned_parquet(conn, config.parquet_marts_dir)

    summary = WarehouseRunSummary(
        run_id=run_id,
        customers_loaded=len(customers),
        products_loaded=len(products),
        orders_read=len(raw_orders),
        orders_valid=len(valid_by_id),
        orders_quarantined=len(quarantined),
        orders_duplicates_removed=duplicates,
        orders_upserted=len(incremental_rows),
        watermark_after=new_watermark,
        mart_daily_rows=daily_rows,
        mart_ltv_rows=ltv_rows,
        completed_revenue=comp_rev,
        completed_margin=comp_margin,
        parquet_files_written=pq_written,
        reconciliation_ok=recon_ok,
    )
    logger.info(
        "Warehouse ELT completado | run_id=%s | leídos=%d | upserted=%d | cuarentena=%d | revenue=%.2f | recon_ok=%s",
        summary.run_id,
        summary.orders_read,
        summary.orders_upserted,
        summary.orders_quarantined,
        summary.completed_revenue,
        summary.reconciliation_ok,
    )
    return summary


def fetch_looker_kpis(db_path: Path) -> dict[str, list[dict[str, Any]]]:
    """Consulta KPIs agregados listos para Looker Studio desde el warehouse local."""
    with closing(sqlite3.connect(db_path, timeout=30.0)) as conn:
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.row_factory = sqlite3.Row
        by_channel = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    channel,
                    SUM(completed_orders) AS completed_orders,
                    ROUND(SUM(completed_revenue), 2) AS completed_revenue,
                    ROUND(SUM(completed_margin), 2) AS completed_margin
                FROM mart_daily_kpis
                GROUP BY channel
                ORDER BY completed_revenue DESC
                """
            ).fetchall()
        ]
        top_customers = [
            dict(r)
            for r in conn.execute(
                """
                SELECT customer_id, full_name, country, segment, completed_orders, lifetime_revenue
                FROM mart_customer_ltv
                WHERE completed_orders > 0
                ORDER BY lifetime_revenue DESC
                LIMIT 5
                """
            ).fetchall()
        ]
    return {"by_channel": by_channel, "top_customers": top_customers}
