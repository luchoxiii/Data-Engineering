"""Tareas modulares del DAG DataOps: extracción, validación/cuarentena, staging, dbt marts y alertas.

Soporta:
- `DB_BACKEND=sqlite`: SQLite local con WAL + busy_timeout (anti-hang en ejecuciones concurrentes).
- `DB_BACKEND=postgres`: PostgreSQL real vía `psycopg` compatible con Docker/Podman,
  GCP Cloud SQL (sockets Unix `/cloudsql/...`), AWS RDS (`sslmode=require`) y Azure Database for PostgreSQL.
"""

from __future__ import annotations

import csv
import json
import math
import sqlite3
import urllib.error
import urllib.request
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import DataOpsConfig, PostgresConfig
from .logger import get_logger
from .security import (
    check_file_size,
    hash_pii_emails_batch,
    is_null_sentinel,
    mask_email_for_quarantine,
    safe_subpath,
    sanitize_csv_values_batch,
    validate_email,
    validate_iso_date,
    validate_webhook_url,
)

logger = get_logger(__name__)

REQUIRED_COLUMNS: tuple[str, ...] = (
    "order_id",
    "order_date",
    "customer_id",
    "customer_email",
    "store_id",
    "region",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "status",
    "notes",
)
VALID_REGIONS = frozenset({"LATAM_SOUTH", "LATAM_NORTH", "NORTH_AMERICA", "EUROPE"})
VALID_CATEGORIES = frozenset({"electronics", "home", "apparel", "sports"})
VALID_STATUSES = frozenset({"completed", "cancelled"})
MAX_QUANTITY = 100_000
MAX_UNIT_PRICE = 1_000_000.0
MAX_NOTES_LEN = 500

SQLITE_SCHEMA = """
CREATE TABLE IF NOT EXISTS orders_landing (
    order_id TEXT PRIMARY KEY,
    order_date TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    customer_email_sha TEXT NOT NULL,
    store_id TEXT NOT NULL,
    region TEXT NOT NULL,
    category TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_pct REAL NOT NULL,
    gross_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    status TEXT NOT NULL,
    logical_date TEXT NOT NULL,
    ingested_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mart_daily_sales (
    order_date TEXT NOT NULL,
    region TEXT NOT NULL,
    category TEXT NOT NULL,
    completed_orders INTEGER NOT NULL,
    cancelled_orders INTEGER NOT NULL,
    total_units INTEGER NOT NULL,
    gross_revenue REAL NOT NULL,
    net_revenue REAL NOT NULL,
    avg_order_value REAL NOT NULL,
    updated_utc TEXT NOT NULL,
    PRIMARY KEY (order_date, region, category)
);

CREATE TABLE IF NOT EXISTS dag_run_audit (
    run_id TEXT PRIMARY KEY,
    dag_id TEXT NOT NULL,
    logical_date TEXT NOT NULL,
    trigger_type TEXT NOT NULL,
    status TEXT NOT NULL,
    rows_read INTEGER NOT NULL,
    rows_valid INTEGER NOT NULL,
    rows_quarantined INTEGER NOT NULL,
    duplicates_removed INTEGER NOT NULL,
    error_rate_pct REAL NOT NULL,
    duration_ms REAL NOT NULL,
    started_utc TEXT NOT NULL,
    finished_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS task_run_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    status TEXT NOT NULL,
    attempts INTEGER NOT NULL,
    duration_ms REAL NOT NULL,
    error_message TEXT NOT NULL,
    executed_utc TEXT NOT NULL,
    UNIQUE(run_id, task_id)
);

CREATE TABLE IF NOT EXISTS sla_alerts (
    alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    logical_date TEXT NOT NULL,
    severity TEXT NOT NULL,
    alert_code TEXT NOT NULL,
    message TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    UNIQUE(run_id, alert_code)
);
"""


class DataQualityGateError(ValueError):
    """Error lanzado cuando falla algún test de calidad dbt-equivalente."""


def open_sqlite_connection(db_path: Path) -> sqlite3.Connection:
    """Abre SQLite con WAL y busy_timeout=10s para prevenir bloqueos concurrentes."""
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    return conn


def open_postgres_connection(pg: PostgresConfig) -> Any:
    """Abre conexión PostgreSQL endurecida (soporta Cloud SQL /cloudsql/, AWS RDS y Azure PostgreSQL)."""
    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError(
            "DB_BACKEND='postgres' requiere instalar `pip install -e .[postgres]`."
        ) from exc

    is_unix_socket = pg.host.startswith("/")
    kwargs: dict[str, Any] = {
        "host": pg.host,
        "dbname": pg.database,
        "user": pg.user,
        "password": pg.password,
        "connect_timeout": pg.connect_timeout,
        "options": "-c lock_timeout=10000 -c statement_timeout=60000",
    }
    if not is_unix_socket:
        kwargs["port"] = pg.port
        if pg.sslmode:
            kwargs["sslmode"] = pg.sslmode
        if pg.sslrootcert:
            kwargs["sslrootcert"] = pg.sslrootcert
    return psycopg.connect(**kwargs)


def ensure_local_db(db_path: Path) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(open_sqlite_connection(db_path)) as conn:
        conn.executescript(SQLITE_SCHEMA)
        conn.commit()


def ensure_backend_ready(config: DataOpsConfig) -> None:
    """Valida e inicializa el backend configurado (fail-fast en PostgreSQL sin credenciales/driver)."""
    if config.db_backend == "sqlite":
        ensure_local_db(config.local_db_path)
        return

    if not config.postgres.password or config.postgres.password.startswith("replace_"):
        raise RuntimeError(
            "DB_BACKEND='postgres' requiere definir POSTGRES_PASSWORD real en .env o entorno. "
            "No se permite fallback silencioso a SQLite."
        )
    ddl_path = config.project_root / "sql" / "01_postgres_schema.sql"
    with closing(open_postgres_connection(config.postgres)) as conn:
        if ddl_path.exists():
            ddl_sql = ddl_path.read_text(encoding="utf-8")
            with conn.cursor() as cur:
                cur.execute(ddl_sql)
            conn.commit()


def _export_quarantine_csv(
    rows: list[dict[str, str]],
    quarantine_dir: Path,
    logical_date: str,
) -> Path | None:
    """Exporta cuarentena idempotente por logical_date, enmascarando PII (A02) y sanitizando CWE-1236."""
    validate_iso_date(logical_date)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = safe_subpath(quarantine_dir, f"quarantine_{logical_date}.csv")
    if not rows:
        if out_path.exists():
            out_path.unlink()
        return None

    fieldnames = [*REQUIRED_COLUMNS, "rejection_reason"]
    seen: set[tuple[str, ...]] = set()
    unique_rows: list[dict[str, str]] = []
    for row in rows:
        masked_row = dict(row)
        masked_row["customer_email"] = mask_email_for_quarantine(row.get("customer_email", ""))
        sig = tuple(str(masked_row.get(k, "")) for k in fieldnames)
        if sig not in seen:
            seen.add(sig)
            unique_rows.append(masked_row)

    safe_cols: dict[str, list[str]] = {}
    for col in fieldnames:
        raw_col = [str(r.get(col, "")) for r in unique_rows]
        safe_cols[col] = sanitize_csv_values_batch(raw_col)

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def task_extract_orders(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 1: Extrae `orders_<logical_date>.csv` validando tamaño, ruta y encabezados únicos."""
    config: DataOpsConfig = ctx["config"]
    logical_date: str = ctx["logical_date"]
    validate_iso_date(logical_date)

    csv_path = safe_subpath(config.source_data_dir, f"orders_{logical_date}.csv")
    size_bytes = check_file_size(csv_path, config.max_input_file_mb)

    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        header_reader = csv.reader(fh)
        raw_headers = next(header_reader, None)
        if not raw_headers:
            raise ValueError(f"Archivo CSV sin encabezados: {csv_path.name}")
        normalized_headers = [c.strip().lower() for c in raw_headers]
        seen_hdr: set[str] = set()
        dup_hdrs = sorted({c for c in normalized_headers if c in seen_hdr or seen_hdr.add(c)})
        if dup_hdrs:
            raise ValueError(f"Encabezados CSV duplicados en '{csv_path.name}': {dup_hdrs}")
        missing = [c for c in REQUIRED_COLUMNS if c not in normalized_headers]
        if missing:
            raise ValueError(f"Columnas faltantes en '{csv_path.name}': {missing}")

        raw_rows: list[dict[str, str]] = []
        for values in header_reader:
            if not values or all(v.strip() == "" for v in values):
                continue
            cleaned = {
                col: (values[idx] if idx < len(values) else "")
                for idx, col in enumerate(normalized_headers)
            }
            raw_rows.append(cleaned)

    ctx["raw_rows"] = raw_rows
    ctx["rows_read"] = len(raw_rows)
    return {"file": csv_path.name, "size_bytes": size_bytes, "rows_read": len(raw_rows)}


def task_validate_and_quarantine(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 2: Valida tipos, rangos, sentinels, overflow, deduplica, hashea PII y exporta cuarentena."""
    config: DataOpsConfig = ctx["config"]
    logical_date: str = ctx["logical_date"]
    raw_rows: list[dict[str, str]] = ctx.get("raw_rows", [])
    export_quarantine: bool = bool(ctx.get("export_quarantine", True))

    valid_by_id: dict[str, dict[str, Any]] = {}
    quarantine_rows: list[dict[str, str]] = []
    duplicates_removed = 0

    for row in raw_rows:
        reasons: list[str] = []
        raw_order_id = row.get("order_id", "").strip()
        order_id = raw_order_id.upper()
        order_date = row.get("order_date", "").strip()
        raw_cust = row.get("customer_id", "").strip()
        customer_id = raw_cust.upper()
        customer_email = row.get("customer_email", "").strip()
        raw_store = row.get("store_id", "").strip()
        store_id = raw_store.upper()
        region = row.get("region", "").strip().upper()
        category = row.get("category", "").strip().lower()
        status = row.get("status", "").strip().lower()
        notes = row.get("notes", "")

        if is_null_sentinel(raw_order_id) or len(order_id) > 64:
            reasons.append("invalid_order_id")
        try:
            validate_iso_date(order_date)
        except ValueError:
            reasons.append("invalid_order_date")
        if is_null_sentinel(raw_cust) or len(customer_id) > 64:
            reasons.append("missing_customer_id")
        if not validate_email(customer_email):
            reasons.append("invalid_customer_email")
        if is_null_sentinel(raw_store) or len(store_id) > 32:
            reasons.append("missing_store_id")
        if region not in VALID_REGIONS:
            reasons.append("invalid_region")
        if category not in VALID_CATEGORIES:
            reasons.append("invalid_category")
        if status not in VALID_STATUSES:
            reasons.append("invalid_status")
        if len(notes) > MAX_NOTES_LEN:
            reasons.append("notes_too_long")

        qty_val = 0
        try:
            qty_f = float(row.get("quantity", "").strip())
            if not math.isfinite(qty_f) or qty_f <= 0 or qty_f > MAX_QUANTITY or qty_f % 1 != 0:
                reasons.append("invalid_quantity")
            else:
                qty_val = int(qty_f)
        except ValueError:
            reasons.append("invalid_quantity")

        price_val = 0.0
        try:
            price_val = float(row.get("unit_price", "").strip())
            if not math.isfinite(price_val) or price_val <= 0.0 or price_val > MAX_UNIT_PRICE:
                reasons.append("invalid_unit_price")
        except ValueError:
            reasons.append("invalid_unit_price")

        disc_val = 0.0
        try:
            raw_disc = row.get("discount_pct", "").strip()
            disc_val = 0.0 if raw_disc == "" else float(raw_disc)
            if not math.isfinite(disc_val) or disc_val < 0.0 or disc_val > 100.0:
                reasons.append("invalid_discount_pct")
        except ValueError:
            reasons.append("invalid_discount_pct")

        gross = round(qty_val * price_val, 2) if not reasons else 0.0
        net = round(gross * (1.0 - disc_val / 100.0), 2) if not reasons else 0.0
        if not reasons and (not math.isfinite(gross) or not math.isfinite(net)):
            reasons.append("numeric_overflow")

        if reasons:
            q = dict(row)
            q["rejection_reason"] = "; ".join(reasons)
            quarantine_rows.append(q)
            continue

        if order_id in valid_by_id:
            duplicates_removed += 1

        valid_by_id[order_id] = {
            "order_id": order_id,
            "order_date": order_date,
            "customer_id": customer_id,
            "customer_email": customer_email,
            "store_id": store_id,
            "region": region,
            "category": category,
            "quantity": qty_val,
            "unit_price": round(price_val, 2),
            "discount_pct": round(disc_val, 2),
            "gross_amount": gross,
            "net_amount": net,
            "status": status,
            "logical_date": logical_date,
        }

    valid_records = list(valid_by_id.values())
    if valid_records:
        hashes = hash_pii_emails_batch([r["customer_email"] for r in valid_records])
        for rec, h in zip(valid_records, hashes):
            rec["customer_email_sha"] = h
            del rec["customer_email"]

    q_path = _export_quarantine_csv(quarantine_rows, config.quarantine_dir, logical_date) if export_quarantine else None
    ctx["valid_records"] = valid_records
    ctx["rows_valid"] = len(valid_records)
    ctx["rows_quarantined"] = len(quarantine_rows)
    ctx["duplicates_removed"] = duplicates_removed
    ctx["quarantine_path"] = str(q_path) if q_path else ""
    return {
        "rows_valid": len(valid_records),
        "rows_quarantined": len(quarantine_rows),
        "duplicates_removed": duplicates_removed,
        "quarantine_file": str(q_path) if q_path else None,
    }


def task_load_staging(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 3: Carga idempotente por logical_date en `orders_landing` (SQLite o PostgreSQL real)."""
    config: DataOpsConfig = ctx["config"]
    logical_date: str = ctx["logical_date"]
    valid_records: list[dict[str, Any]] = ctx.get("valid_records", [])
    ensure_backend_ready(config)

    now_utc = datetime.now(timezone.utc).isoformat()
    affected_dates: set[str] = {logical_date}
    for r in valid_records:
        affected_dates.add(str(r["order_date"]))

    params = [
        (
            r["order_id"],
            r["order_date"],
            r["customer_id"],
            r["customer_email_sha"],
            r["store_id"],
            r["region"],
            r["category"],
            r["quantity"],
            r["unit_price"],
            r["discount_pct"],
            r["gross_amount"],
            r["net_amount"],
            r["status"],
            logical_date,
            now_utc,
        )
        for r in valid_records
    ]

    if config.db_backend == "postgres":
        with closing(open_postgres_connection(config.postgres)) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT DISTINCT order_date::TEXT FROM raw.orders_landing WHERE logical_date = %s",
                    (logical_date,),
                )
                for (dt,) in cur.fetchall():
                    affected_dates.add(str(dt))
                cur.execute("DELETE FROM raw.orders_landing WHERE logical_date = %s", (logical_date,))
                if params:
                    cur.executemany(
                        """
                        INSERT INTO raw.orders_landing (
                            order_id, order_date, customer_id, customer_email_sha, store_id,
                            region, category, quantity, unit_price, discount_pct,
                            gross_amount, net_amount, status, logical_date, ingested_utc
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (order_id) DO UPDATE SET
                            order_date = EXCLUDED.order_date,
                            customer_id = EXCLUDED.customer_id,
                            customer_email_sha = EXCLUDED.customer_email_sha,
                            store_id = EXCLUDED.store_id,
                            region = EXCLUDED.region,
                            category = EXCLUDED.category,
                            quantity = EXCLUDED.quantity,
                            unit_price = EXCLUDED.unit_price,
                            discount_pct = EXCLUDED.discount_pct,
                            gross_amount = EXCLUDED.gross_amount,
                            net_amount = EXCLUDED.net_amount,
                            status = EXCLUDED.status,
                            logical_date = EXCLUDED.logical_date,
                            ingested_utc = EXCLUDED.ingested_utc
                        """,
                        params,
                    )
            conn.commit()
    else:
        with closing(open_sqlite_connection(config.local_db_path)) as conn:
            prev_dates = conn.execute(
                "SELECT DISTINCT order_date FROM orders_landing WHERE logical_date = ?",
                (logical_date,),
            ).fetchall()
            for (dt,) in prev_dates:
                affected_dates.add(str(dt))

            conn.execute("DELETE FROM orders_landing WHERE logical_date = ?", (logical_date,))
            conn.executemany(
                """
                INSERT OR REPLACE INTO orders_landing (
                    order_id, order_date, customer_id, customer_email_sha, store_id,
                    region, category, quantity, unit_price, discount_pct,
                    gross_amount, net_amount, status, logical_date, ingested_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                params,
            )
            conn.commit()

    ctx["affected_order_dates"] = sorted(affected_dates)
    return {
        "loaded_rows": len(valid_records),
        "logical_date": logical_date,
        "affected_order_dates": ctx["affected_order_dates"],
    }


def task_transform_dbt_marts(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 4: Materializa `mart_daily_sales` idempotentemente para todas las order_date afectadas."""
    config: DataOpsConfig = ctx["config"]
    logical_date: str = ctx["logical_date"]
    affected_dates: list[str] = list(ctx.get("affected_order_dates") or [logical_date])
    ensure_backend_ready(config)

    now_utc = datetime.now(timezone.utc).isoformat()
    total_mart_rows = 0

    if config.db_backend == "postgres":
        with closing(open_postgres_connection(config.postgres)) as conn:
            with conn.cursor() as cur:
                for target_date in affected_dates:
                    cur.execute("DELETE FROM marts.mart_daily_sales WHERE order_date = %s", (target_date,))
                    cur.execute(
                        """
                        INSERT INTO marts.mart_daily_sales (
                            order_date, region, category, completed_orders, cancelled_orders,
                            total_units, gross_revenue, net_revenue, avg_order_value, updated_utc
                        )
                        SELECT
                            order_date,
                            region,
                            category,
                            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_orders,
                            SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_orders,
                            SUM(CASE WHEN status = 'completed' THEN quantity ELSE 0 END) AS total_units,
                            ROUND(SUM(CASE WHEN status = 'completed' THEN gross_amount ELSE 0.0 END)::NUMERIC, 2) AS gross_revenue,
                            ROUND(SUM(CASE WHEN status = 'completed' THEN net_amount ELSE 0.0 END)::NUMERIC, 2) AS net_revenue,
                            ROUND(
                                COALESCE(
                                    SUM(CASE WHEN status = 'completed' THEN net_amount ELSE 0.0 END)::NUMERIC
                                    / NULLIF(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
                                    0.0
                                ),
                                2
                            ) AS avg_order_value,
                            %s
                        FROM raw.orders_landing
                        WHERE order_date = %s
                        GROUP BY order_date, region, category
                        """,
                        (now_utc, target_date),
                    )
                    cur.execute("SELECT COUNT(*) FROM marts.mart_daily_sales WHERE order_date = %s", (target_date,))
                    total_mart_rows += int(cur.fetchone()[0])
            conn.commit()
    else:
        with closing(open_sqlite_connection(config.local_db_path)) as conn:
            for target_date in affected_dates:
                conn.execute("DELETE FROM mart_daily_sales WHERE order_date = ?", (target_date,))
                conn.execute(
                    """
                    INSERT INTO mart_daily_sales (
                        order_date, region, category, completed_orders, cancelled_orders,
                        total_units, gross_revenue, net_revenue, avg_order_value, updated_utc
                    )
                    SELECT
                        order_date,
                        region,
                        category,
                        SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END) AS completed_orders,
                        SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled_orders,
                        SUM(CASE WHEN status = 'completed' THEN quantity ELSE 0 END) AS total_units,
                        ROUND(SUM(CASE WHEN status = 'completed' THEN gross_amount ELSE 0.0 END), 2) AS gross_revenue,
                        ROUND(SUM(CASE WHEN status = 'completed' THEN net_amount ELSE 0.0 END), 2) AS net_revenue,
                        ROUND(
                            COALESCE(
                                SUM(CASE WHEN status = 'completed' THEN net_amount ELSE 0.0 END)
                                / NULLIF(SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), 0),
                                0.0
                            ),
                            2
                        ) AS avg_order_value,
                        ?
                    FROM orders_landing
                    WHERE order_date = ?
                    GROUP BY order_date, region, category
                    """,
                    (now_utc, target_date),
                )
                cnt = conn.execute(
                    "SELECT COUNT(*) FROM mart_daily_sales WHERE order_date = ?",
                    (target_date,),
                ).fetchone()[0]
                total_mart_rows += int(cnt)
            conn.commit()

    ctx["mart_rows"] = total_mart_rows
    return {"mart_rows_materialized": total_mart_rows, "affected_order_dates": affected_dates}


def task_run_quality_tests(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 5: Ejecuta pruebas automáticas equivalentes a `dbt test` sobre las fechas afectadas."""
    config: DataOpsConfig = ctx["config"]
    logical_date: str = ctx["logical_date"]
    affected_dates: list[str] = list(ctx.get("affected_order_dates") or [logical_date])
    ensure_backend_ready(config)

    failures: list[str] = []
    if config.db_backend == "postgres":
        with closing(open_postgres_connection(config.postgres)) as conn:
            with conn.cursor() as cur:
                for target_date in affected_dates:
                    cur.execute(
                        """
                        SELECT COUNT(*) FROM marts.mart_daily_sales
                        WHERE order_date = %s
                          AND (net_revenue < 0 OR completed_orders < 0 OR gross_revenue < net_revenue)
                        """,
                        (target_date,),
                    )
                    bad_rev = int(cur.fetchone()[0])
                    if bad_rev > 0:
                        failures.append(f"assert_positive_daily_revenue[{target_date}]: {bad_rev} filas inválidas")

                cur.execute(
                    """
                    SELECT COUNT(*) FROM (
                        SELECT order_id FROM raw.orders_landing
                        WHERE logical_date = %s
                        GROUP BY order_id HAVING COUNT(*) > 1
                    ) AS d
                    """,
                    (logical_date,),
                )
                dup_ids = int(cur.fetchone()[0])
                if dup_ids > 0:
                    failures.append(f"unique_order_id: {dup_ids} claves duplicadas")

                cur.execute(
                    """
                    SELECT COUNT(*) FROM raw.orders_landing
                    WHERE logical_date = %s
                      AND (status NOT IN ('completed', 'cancelled')
                           OR region NOT IN ('LATAM_SOUTH', 'LATAM_NORTH', 'NORTH_AMERICA', 'EUROPE'))
                    """,
                    (logical_date,),
                )
                bad_domain = int(cur.fetchone()[0])
                if bad_domain > 0:
                    failures.append(f"accepted_values: {bad_domain} valores fuera de dominio")

                total_marts = 0
                for target_date in affected_dates:
                    cur.execute("SELECT COUNT(*) FROM marts.mart_daily_sales WHERE order_date = %s", (target_date,))
                    total_marts += int(cur.fetchone()[0])
                if ctx.get("rows_valid", 0) > 0 and total_marts == 0:
                    failures.append("mart_daily_sales vacío pese a existir pedidos válidos")
    else:
        with closing(open_sqlite_connection(config.local_db_path)) as conn:
            for target_date in affected_dates:
                bad_rev = conn.execute(
                    """
                    SELECT COUNT(*) FROM mart_daily_sales
                    WHERE order_date = ?
                      AND (net_revenue < 0 OR completed_orders < 0 OR gross_revenue < net_revenue)
                    """,
                    (target_date,),
                ).fetchone()[0]
                if bad_rev > 0:
                    failures.append(f"assert_positive_daily_revenue[{target_date}]: {bad_rev} filas inválidas")

            dup_ids = conn.execute(
                """
                SELECT COUNT(*) FROM (
                    SELECT order_id FROM orders_landing
                    WHERE logical_date = ?
                    GROUP BY order_id HAVING COUNT(*) > 1
                )
                """,
                (logical_date,),
            ).fetchone()[0]
            if dup_ids > 0:
                failures.append(f"unique_order_id: {dup_ids} claves duplicadas")

            bad_domain = conn.execute(
                """
                SELECT COUNT(*) FROM orders_landing
                WHERE logical_date = ?
                  AND (status NOT IN ('completed', 'cancelled')
                       OR region NOT IN ('LATAM_SOUTH', 'LATAM_NORTH', 'NORTH_AMERICA', 'EUROPE'))
                """,
                (logical_date,),
            ).fetchone()[0]
            if bad_domain > 0:
                failures.append(f"accepted_values: {bad_domain} valores fuera de dominio")

            total_marts = 0
            for target_date in affected_dates:
                total_marts += int(
                    conn.execute(
                        "SELECT COUNT(*) FROM mart_daily_sales WHERE order_date = ?",
                        (target_date,),
                    ).fetchone()[0]
                )
            if ctx.get("rows_valid", 0) > 0 and total_marts == 0:
                failures.append("mart_daily_sales vacío pese a existir pedidos válidos")

    if failures:
        raise DataQualityGateError("Fallo en pruebas de calidad dbt: " + " | ".join(failures))
    return {"tests_passed": 4, "affected_order_dates": affected_dates}


def dispatch_alert_webhook(url: str, payload: dict[str, Any], timeout: float = 5.0) -> bool:
    """Envía alertas operativas a un webhook HTTPS validado contra SSRF (OWASP A10) con timeout acotado."""
    safe_url = validate_webhook_url(url)
    if not safe_url:
        return False
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        safe_url,
        data=body,
        headers={"Content-Type": "application/json", "User-Agent": "dataops-orchestrator/0.1"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 - URL validada HTTPS pública (A10)
            return 200 <= int(getattr(resp, "status", 200)) < 300
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        logger.warning("DATAOPS_WEBHOOK_DELIVERY_FAILED | url=%s | error=%s", safe_url, type(exc).__name__)
        return False


def task_publish_metrics_and_alerts(ctx: dict[str, Any]) -> dict[str, Any]:
    """Etapa 6: Calcula tasa de error/cuarentena y registra alertas idempotentes (SQLite o PostgreSQL)."""
    config: DataOpsConfig = ctx["config"]
    run_id: str = ctx["run_id"]
    logical_date: str = ctx["logical_date"]
    rows_read: int = int(ctx.get("rows_read", 0))
    rows_quarantined: int = int(ctx.get("rows_quarantined", 0))

    error_rate = (rows_quarantined / rows_read) if rows_read > 0 else 0.0
    alerts_emitted: list[str] = []
    now_utc = datetime.now(timezone.utc).isoformat()

    if error_rate > config.error_rate_alert_threshold:
        msg = (
            f"Tasa de cuarentena {error_rate * 100:.2f}% supera umbral "
            f"{config.error_rate_alert_threshold * 100:.1f}% para logical_date={logical_date}"
        )
        alerts_emitted.append(f"HIGH_QUARANTINE_RATE: {msg}")
        if config.db_backend == "postgres":
            with closing(open_postgres_connection(config.postgres)) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO ops.dag_run_audit (
                            run_id, dag_id, logical_date, trigger_type, status,
                            started_utc, finished_utc
                        ) VALUES (%s, 'retail_dataops_daily', %s, 'stage', 'RUNNING', %s, %s)
                        ON CONFLICT (run_id) DO NOTHING
                        """,
                        (run_id, logical_date, now_utc, now_utc),
                    )
                    cur.execute(
                        """
                        INSERT INTO ops.sla_alerts (run_id, logical_date, severity, alert_code, message, created_utc)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (run_id, alert_code) DO UPDATE SET
                            logical_date = EXCLUDED.logical_date,
                            severity = EXCLUDED.severity,
                            message = EXCLUDED.message,
                            created_utc = EXCLUDED.created_utc
                        """,
                        (run_id, logical_date, "WARNING", "HIGH_QUARANTINE_RATE", msg, now_utc),
                    )
                conn.commit()
        else:
            with closing(open_sqlite_connection(config.local_db_path)) as conn:
                conn.execute(
                    """
                    INSERT INTO sla_alerts (run_id, logical_date, severity, alert_code, message, created_utc)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(run_id, alert_code) DO UPDATE SET
                        logical_date = excluded.logical_date,
                        severity = excluded.severity,
                        message = excluded.message,
                        created_utc = excluded.created_utc
                    """,
                    (run_id, logical_date, "WARNING", "HIGH_QUARANTINE_RATE", msg, now_utc),
                )
                conn.commit()
        logger.warning("DATAOPS_ALERT | %s", msg)
        if config.alert_webhook_url:
            dispatch_alert_webhook(
                config.alert_webhook_url,
                {
                    "run_id": run_id,
                    "logical_date": logical_date,
                    "severity": "WARNING",
                    "alert_code": "HIGH_QUARANTINE_RATE",
                    "message": msg,
                },
            )

    ctx["error_rate_pct"] = round(error_rate * 100.0, 2)
    ctx["alerts_emitted"] = alerts_emitted
    return {"error_rate_pct": ctx["error_rate_pct"], "alerts_emitted": alerts_emitted}
