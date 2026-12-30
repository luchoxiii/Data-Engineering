"""Motor Lakehouse Medallion (Bronze -> Silver -> Gold) unificado: Parquet atómico + Serving SQLite WAL reconciliados."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
import threading
import time
import uuid
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

if sys.platform == "win32":
    import msvcrt
else:  # pragma: no cover - POSIX
    import fcntl

_LH_LOCKS_GUARD = threading.Lock()
_LH_LOCKS: dict[Path, threading.Lock] = {}


def _get_lh_lock(target: Path) -> threading.Lock:
    key = target.resolve()
    with _LH_LOCKS_GUARD:
        lk = _LH_LOCKS.get(key)
        if lk is None:
            lk = threading.Lock()
            _LH_LOCKS[key] = lk
        return lk


def _try_acquire_os_lock(fd: int) -> bool:
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:  # pragma: no cover - POSIX
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return True
    except OSError:
        return False


def _release_os_lock(fd: int) -> None:
    try:
        if sys.platform == "win32":
            os.lseek(fd, 0, os.SEEK_SET)
            msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
        else:  # pragma: no cover - POSIX
            fcntl.flock(fd, fcntl.LOCK_UN)
    except OSError:
        pass

import pyarrow as pa
import pyarrow.parquet as pq

from .ingestion import IngestionResult
from .security import safe_subpath

SERVING_DDL = """
CREATE TABLE IF NOT EXISTS silver_orders (
    order_id TEXT PRIMARY KEY,
    event_id TEXT NOT NULL,
    event_timestamp_utc TEXT NOT NULL,
    event_date TEXT NOT NULL,
    window_start_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    channel TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    customer_id_hash TEXT NOT NULL,
    customer_email_masked TEXT NOT NULL,
    ingestion_source TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    is_late_event INTEGER NOT NULL,
    payload_sha256 TEXT NOT NULL DEFAULT ''
);

CREATE TABLE IF NOT EXISTS platform_watermarks (
    stream_name TEXT PRIMARY KEY,
    watermark_utc TEXT NOT NULL,
    updated_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS mart_platform_kpis (
    event_date TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    channel TEXT NOT NULL,
    orders_count INTEGER NOT NULL,
    gross_revenue REAL NOT NULL,
    avg_order_value REAL NOT NULL,
    stream_orders_count INTEGER NOT NULL,
    batch_orders_count INTEGER NOT NULL,
    PRIMARY KEY (event_date, region, currency, channel)
);

CREATE TABLE IF NOT EXISTS stream_window_metrics (
    window_start_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    events_count INTEGER NOT NULL,
    total_amount REAL NOT NULL,
    late_events_count INTEGER NOT NULL,
    PRIMARY KEY (window_start_utc, region, currency)
);
"""

BRONZE_SCHEMA = pa.schema(
    [
        pa.field("raw_event_id", pa.string()),
        pa.field("payload_sha256", pa.string()),
        pa.field("payload_json", pa.string()),
    ]
)

SILVER_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string()),
        pa.field("event_id", pa.string()),
        pa.field("event_timestamp_utc", pa.string()),
        pa.field("event_date", pa.string()),
        pa.field("window_start_utc", pa.string()),
        pa.field("region", pa.string()),
        pa.field("currency", pa.string()),
        pa.field("channel", pa.string()),
        pa.field("status", pa.string()),
        pa.field("quantity", pa.int64()),
        pa.field("unit_price", pa.float64()),
        pa.field("discount_amount", pa.float64()),
        pa.field("net_amount", pa.float64()),
        pa.field("customer_id_hash", pa.string()),
        pa.field("customer_email_masked", pa.string()),
        pa.field("ingestion_source", pa.string()),
        pa.field("partition_id", pa.int64()),
        pa.field("is_late_event", pa.bool_()),
        pa.field("payload_sha256", pa.string()),
    ]
)

GOLD_SCHEMA = pa.schema(
    [
        pa.field("event_date", pa.string()),
        pa.field("region", pa.string()),
        pa.field("currency", pa.string()),
        pa.field("channel", pa.string()),
        pa.field("orders_count", pa.int64()),
        pa.field("gross_revenue", pa.float64()),
        pa.field("avg_order_value", pa.float64()),
        pa.field("stream_orders_count", pa.int64()),
        pa.field("batch_orders_count", pa.int64()),
    ]
)


@dataclass(frozen=True)
class LakehouseArtifacts:
    bronze_parquet_path: str
    silver_parquet_path: str
    gold_parquet_path: str
    serving_db_path: str
    silver_rows_persisted: int
    gold_kpis_rows: int
    stream_windows_rows: int
    reconciliation_delta: float
    commit_version: int = 1


@contextmanager
def _lakehouse_commit_lock(lakehouse_dir: Path, timeout_seconds: float = 15.0, stale_seconds: float = 60.0) -> Iterator[None]:
    """Coordinación exclusiva cross-hilo y cross-proceso garantizada por lock del kernel SO + token de propiedad."""
    _ = stale_seconds  # conservado por firma; el lock del kernel nunca expira mientras el proceso dueño siga activo
    lakehouse_dir.mkdir(parents=True, exist_ok=True)
    os_lock_path = lakehouse_dir / ".lakehouse_commit.flock"
    marker_path = lakehouse_dir / ".lakehouse_commit.lock"
    inproc = _get_lh_lock(os_lock_path)
    if not inproc.acquire(timeout=timeout_seconds):
        raise TimeoutError(f"No se pudo adquirir lock intra-proceso Lakehouse tras {timeout_seconds}s.")

    owner_token = f"{os.getpid()}:{uuid.uuid4().hex}"
    lock_fd: int | None = None
    try:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                lock_fd = os.open(str(os_lock_path), os.O_CREAT | os.O_RDWR)
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"No se pudo abrir archivo lock Lakehouse tras {timeout_seconds}s.")
                time.sleep(0.01)
                continue
            if _try_acquire_os_lock(lock_fd):
                break
            os.close(lock_fd)
            lock_fd = None
            if time.monotonic() >= deadline:
                raise TimeoutError(f"No se pudo adquirir lock exclusivo SO Lakehouse tras {timeout_seconds}s.")
            time.sleep(0.01)

        try:
            marker_path.write_text(owner_token, encoding="utf-8")
            yield
        finally:
            try:
                if marker_path.exists() and marker_path.read_text(encoding="utf-8").strip() == owner_token:
                    marker_path.unlink(missing_ok=True)
            except OSError:
                pass
            if lock_fd is not None:
                _release_os_lock(lock_fd)
                os.close(lock_fd)
    finally:
        inproc.release()


def write_parquet_atomic(rows: list[dict[str, Any]], target_path: Path, schema: pa.Schema | None = None) -> Path:
    """Escribe Parquet con temporal único por operación, esquema explícito obligatorio en vacío y readback antes del swap."""
    if not rows and schema is None:
        raise ValueError("Se requiere schema Arrow explícito al escribir un archivo Parquet vacío (sin empty_placeholder).")
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_name(f".{target_path.name}.{uuid.uuid4().hex[:10]}.tmp")
    try:
        table = pa.Table.from_pylist(rows, schema=schema)
        pq.write_table(table, tmp_path, compression="snappy")
        with tmp_path.open("rb") as fh:
            verified = pq.read_table(fh)
            verified_rows = verified.num_rows
        if verified_rows != len(rows):
            raise IOError(f"Readback Parquet inconsistente: esperadas {len(rows)}, leídas {verified_rows}")
        os.replace(tmp_path, target_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return target_path


def _normalize_iso_micro_utc(raw_ts: str) -> str:
    """Normaliza cualquier timestamp ISO-8601 UTC heredado a formato canónico fijo `%Y-%m-%dT%H:%M:%S.%fZ`."""
    cleaned = raw_ts.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(cleaned)
    dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _open_serving_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    conn.executescript(SERVING_DDL)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(silver_orders)").fetchall()}
    if "payload_sha256" not in cols:
        conn.execute("ALTER TABLE silver_orders ADD COLUMN payload_sha256 TEXT NOT NULL DEFAULT ''")
    # Migrar timestamps heredados sin microsegundos (ej. '...00Z' vs '...00.900000Z') para orden lexicográfico exacto
    legacy_rows = conn.execute(
        "SELECT order_id, event_timestamp_utc FROM silver_orders WHERE event_timestamp_utc NOT LIKE '%.______Z'"
    ).fetchall()
    for oid, ts_raw in legacy_rows:
        try:
            norm_ts = _normalize_iso_micro_utc(str(ts_raw))
            conn.execute("UPDATE silver_orders SET event_timestamp_utc = ? WHERE order_id = ?", (norm_ts, oid))
        except ValueError:
            continue
    return conn


def load_persisted_watermark(db_path: Path, stream_name: str = "orders_stream") -> str | None:
    if not db_path.exists():
        return None
    with closing(_open_serving_db(db_path)) as conn:
        row = conn.execute(
            "SELECT watermark_utc FROM platform_watermarks WHERE stream_name = ?",
            (stream_name,),
        ).fetchone()
        return str(row[0]) if row else None


def persist_medallion_lakehouse(
    ingestion: IngestionResult,
    lakehouse_dir: Path,
    serving_db_path: Path,
) -> LakehouseArtifacts:
    """Unifica el estado de referencia en SQLite WAL + Parquet bajo coordinación exclusiva y versión monotónica."""
    with _lakehouse_commit_lock(lakehouse_dir):
        version_file = lakehouse_dir / "_commit_version.json"
        prev_ver = int(json.loads(version_file.read_text(encoding="utf-8")).get("version", 0)) if version_file.exists() else 0
        commit_version = prev_ver + 1

        bronze_path_target = safe_subpath(lakehouse_dir, "bronze", "orders_raw.parquet")
        existing_bronze: list[dict[str, Any]] = []
        if bronze_path_target.exists():
            with bronze_path_target.open("rb") as fh:
                existing_bronze = pq.read_table(fh).to_pylist()
        seen_bronze: set[tuple[str, str]] = set()
        merged_bronze: list[dict[str, Any]] = []
        for row in existing_bronze:
            pjson = str(row.get("payload_json", ""))
            psha = str(row.get("payload_sha256") or hashlib.sha256(pjson.encode("utf-8")).hexdigest())
            rid = str(row.get("raw_event_id", ""))
            key = (rid, psha)
            if key not in seen_bronze:
                seen_bronze.add(key)
                merged_bronze.append({"raw_event_id": rid, "payload_sha256": psha, "payload_json": pjson})
        for r in ingestion.bronze_records:
            pjson = json.dumps(r, sort_keys=True)
            psha = hashlib.sha256(pjson.encode("utf-8")).hexdigest()
            rid = str(r.get("event_id", ""))
            key = (rid, psha)
            if key not in seen_bronze:
                seen_bronze.add(key)
                merged_bronze.append({"raw_event_id": rid, "payload_sha256": psha, "payload_json": pjson})
        bronze_path = write_parquet_atomic(merged_bronze, bronze_path_target, schema=BRONZE_SCHEMA)

        # 1. Consolidar estado de referencia en SQLite WAL (UPSERT condicional por antigüedad del evento)
        with closing(_open_serving_db(serving_db_path)) as conn:
            conn.row_factory = sqlite3.Row
            for ev in ingestion.silver_events:
                conn.execute(
                    """
                    INSERT INTO silver_orders (
                        order_id, event_id, event_timestamp_utc, event_date, window_start_utc,
                        region, currency, channel, status, quantity, unit_price, discount_amount,
                        net_amount, customer_id_hash, customer_email_masked, ingestion_source,
                        partition_id, is_late_event, payload_sha256
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(order_id) DO UPDATE SET
                        event_id = excluded.event_id,
                        event_timestamp_utc = excluded.event_timestamp_utc,
                        event_date = excluded.event_date,
                        window_start_utc = excluded.window_start_utc,
                        region = excluded.region,
                        currency = excluded.currency,
                        channel = excluded.channel,
                        status = excluded.status,
                        quantity = excluded.quantity,
                        unit_price = excluded.unit_price,
                        discount_amount = excluded.discount_amount,
                        net_amount = excluded.net_amount,
                        customer_id_hash = excluded.customer_id_hash,
                        customer_email_masked = excluded.customer_email_masked,
                        ingestion_source = excluded.ingestion_source,
                        partition_id = excluded.partition_id,
                        is_late_event = excluded.is_late_event,
                        payload_sha256 = excluded.payload_sha256
                    WHERE (excluded.event_timestamp_utc, excluded.event_id, excluded.payload_sha256)
                        > (silver_orders.event_timestamp_utc, silver_orders.event_id, silver_orders.payload_sha256)
                    """,
                    (
                        ev.order_id,
                        ev.event_id,
                        ev.event_timestamp_utc,
                        ev.event_date,
                        ev.window_start_utc,
                        ev.region,
                        ev.currency,
                        ev.channel,
                        ev.status,
                        ev.quantity,
                        ev.unit_price,
                        ev.discount_amount,
                        ev.net_amount,
                        ev.customer_id_hash,
                        ev.customer_email_masked,
                        ev.ingestion_source,
                        ev.partition_id,
                        1 if ev.is_late_event else 0,
                        ev.payload_sha256,
                    ),
                )

            # Persistir watermarks monotónicos independientes por fuente ('orders_stream' y 'orders_batch')
            now_wm_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            if ingestion.stream_watermark_utc is not None and any(
                ev.ingestion_source == "stream" for ev in ingestion.silver_events
            ):
                conn.execute(
                    """
                    INSERT INTO platform_watermarks (stream_name, watermark_utc, updated_utc)
                    VALUES ('orders_stream', ?, ?)
                    ON CONFLICT(stream_name) DO UPDATE SET
                        watermark_utc = excluded.watermark_utc,
                        updated_utc = excluded.updated_utc
                    WHERE excluded.watermark_utc > platform_watermarks.watermark_utc
                    """,
                    (ingestion.stream_watermark_utc, now_wm_utc),
                )
            if ingestion.batch_watermark_utc is not None and any(
                ev.ingestion_source == "batch" for ev in ingestion.silver_events
            ):
                conn.execute(
                    """
                    INSERT INTO platform_watermarks (stream_name, watermark_utc, updated_utc)
                    VALUES ('orders_batch', ?, ?)
                    ON CONFLICT(stream_name) DO UPDATE SET
                        watermark_utc = excluded.watermark_utc,
                        updated_utc = excluded.updated_utc
                    WHERE excluded.watermark_utc > platform_watermarks.watermark_utc
                    """,
                    (ingestion.batch_watermark_utc, now_wm_utc),
                )

            # 2. Reconstruir Gold marts y ventanas acumuladas desde el estado unificado silver_orders (preserva histórico multi-lote)
            conn.execute("DELETE FROM mart_platform_kpis;")
            conn.execute(
                """
                INSERT INTO mart_platform_kpis (
                    event_date, region, currency, channel, orders_count,
                    gross_revenue, avg_order_value, stream_orders_count, batch_orders_count
                )
                SELECT
                    event_date,
                    region,
                    currency,
                    channel,
                    COUNT(DISTINCT order_id),
                    ROUND(SUM(net_amount), 2),
                    ROUND(AVG(net_amount), 2),
                    SUM(CASE WHEN ingestion_source = 'stream' THEN 1 ELSE 0 END),
                    SUM(CASE WHEN ingestion_source = 'batch' THEN 1 ELSE 0 END)
                FROM silver_orders
                WHERE status = 'COMPLETED'
                GROUP BY event_date, region, currency, channel
                """
            )

            conn.execute("DELETE FROM stream_window_metrics;")
            conn.execute(
                """
                INSERT INTO stream_window_metrics (
                    window_start_utc, region, currency, events_count, total_amount, late_events_count
                )
                SELECT
                    window_start_utc,
                    region,
                    currency,
                    COUNT(DISTINCT order_id),
                    ROUND(SUM(net_amount), 2),
                    SUM(is_late_event)
                FROM silver_orders
                WHERE ingestion_source = 'stream' AND status = 'COMPLETED'
                GROUP BY window_start_utc, region, currency
                """
            )

            unified_silver = [
                {
                    **dict(r),
                    "is_late_event": bool(r["is_late_event"]),
                }
                for r in conn.execute(
                    """
                    SELECT order_id, event_id, event_timestamp_utc, event_date, window_start_utc,
                           region, currency, channel, status, quantity, unit_price, discount_amount,
                           net_amount, customer_id_hash, customer_email_masked, ingestion_source,
                           partition_id, is_late_event, payload_sha256
                    FROM silver_orders
                    ORDER BY event_timestamp_utc ASC, order_id ASC
                    """
                ).fetchall()
            ]
            unified_gold = [
                dict(r)
                for r in conn.execute(
                    """
                    SELECT event_date, region, currency, channel, orders_count,
                           gross_revenue, avg_order_value, stream_orders_count, batch_orders_count
                    FROM mart_platform_kpis
                    ORDER BY event_date ASC, region ASC, currency ASC, channel ASC
                    """
                ).fetchall()
            ]

            silver_total_db = float(
                conn.execute(
                    "SELECT COALESCE(ROUND(SUM(net_amount), 2), 0.0) FROM silver_orders WHERE status = 'COMPLETED'"
                ).fetchone()[0]
            )
            gold_total_db = float(
                conn.execute("SELECT COALESCE(ROUND(SUM(gross_revenue), 2), 0.0) FROM mart_platform_kpis").fetchone()[0]
            )
            silver_count = len(unified_silver)
            gold_count = len(unified_gold)
            stream_win_count = int(conn.execute("SELECT COUNT(*) FROM stream_window_metrics").fetchone()[0])

            conn.commit()
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

        # 3. Materializar Parquet Silver y Gold desde el MISMO estado unificado y reconciliar ambos destinos
        silver_path = write_parquet_atomic(
            unified_silver,
            safe_subpath(lakehouse_dir, "silver", "orders_clean.parquet"),
            schema=SILVER_SCHEMA,
        )
        gold_path = write_parquet_atomic(
            unified_gold,
            safe_subpath(lakehouse_dir, "gold", "mart_platform_kpis.parquet"),
            schema=GOLD_SCHEMA,
        )

        with gold_path.open("rb") as fh:
            gold_pq_rows = pq.read_table(fh).to_pylist()
        gold_total_pq = round(sum(float(r["gross_revenue"]) for r in gold_pq_rows), 2)
        delta_db = abs(silver_total_db - gold_total_db)
        delta_cross = abs(gold_total_pq - gold_total_db)

        ver_tmp = version_file.with_name(f"._commit_version.{uuid.uuid4().hex[:8]}.tmp")
        ver_tmp.write_text(json.dumps({"version": commit_version}, indent=2), encoding="utf-8")
        os.replace(ver_tmp, version_file)

        return LakehouseArtifacts(
            bronze_parquet_path=str(bronze_path),
            silver_parquet_path=str(silver_path),
            gold_parquet_path=str(gold_path),
            serving_db_path=str(serving_db_path),
            silver_rows_persisted=silver_count,
            gold_kpis_rows=gold_count,
            stream_windows_rows=stream_win_count,
            reconciliation_delta=round(max(delta_db, delta_cross), 4),
            commit_version=commit_version,
        )
