"""Stream CDC Delta Consumption, Task MERGE a Silver, Dynamic Table Gold, Parquet atómico, conciliación y WORM."""

from __future__ import annotations

import csv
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

import pyarrow as pa
import pyarrow.parquet as pq

from .security import safe_subpath, sanitize_csv_values_batch, validate_run_id
from .stage_loader import CopyIntoResult, open_snowflake_sim_db

if sys.platform == "win32":
    import msvcrt
else:  # pragma: no cover - POSIX
    import fcntl

_SF_LOCKS_GUARD = threading.Lock()
_SF_LOCKS: dict[Path, threading.Lock] = {}


def _get_lock(target: Path) -> threading.Lock:
    key = target.resolve()
    with _SF_LOCKS_GUARD:
        lk = _SF_LOCKS.get(key)
        if lk is None:
            lk = threading.Lock()
            _SF_LOCKS[key] = lk
        return lk


def _try_os_lock(fd: int) -> bool:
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


SILVER_PARQUET_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string()),
        pa.field("order_date", pa.string()),
        pa.field("updated_at_utc", pa.string()),
        pa.field("region", pa.string()),
        pa.field("currency", pa.string()),
        pa.field("status", pa.string()),
        pa.field("quantity", pa.int64()),
        pa.field("unit_price", pa.float64()),
        pa.field("discount_amount", pa.float64()),
        pa.field("net_amount", pa.float64()),
        pa.field("customer_email_hash", pa.string()),
        pa.field("source_file", pa.string()),
        pa.field("payload_sha256", pa.string()),
    ]
)

GOLD_PARQUET_SCHEMA = pa.schema(
    [
        pa.field("order_date", pa.string()),
        pa.field("region", pa.string()),
        pa.field("currency", pa.string()),
        pa.field("orders_count", pa.int64()),
        pa.field("gross_revenue", pa.float64()),
        pa.field("avg_order_value", pa.float64()),
        pa.field("refreshed_at_utc", pa.string()),
    ]
)


@dataclass(frozen=True)
class CdcTransformResult:
    stream_has_data: bool
    previous_stream_offset: int
    new_stream_offset: int
    cdc_rows_consumed: int
    silver_rows_total: int
    gold_rows_total: int
    reconciliation_delta: float
    silver_parquet_path: str
    gold_parquet_path: str
    manifest_path: str = ""
    parquet_version: int = 0


MANIFEST_FILENAME = "manifest.json"


@contextmanager
def _elt_lock(parquet_dir: Path, timeout_seconds: float = 15.0) -> Iterator[None]:
    parquet_dir.mkdir(parents=True, exist_ok=True)
    os_lock_path = parquet_dir / ".snowflake_elt.flock"
    inproc = _get_lock(os_lock_path)
    if not inproc.acquire(timeout=timeout_seconds):
        raise TimeoutError("Timeout adquiriendo lock intra-proceso Snowflake ELT.")
    lock_fd: int | None = None
    try:
        deadline = time.monotonic() + timeout_seconds
        while True:
            try:
                lock_fd = os.open(str(os_lock_path), os.O_CREAT | os.O_RDWR)
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError("No se pudo abrir archivo lock OS Snowflake ELT.")
                time.sleep(0.01)
                continue
            if _try_os_lock(lock_fd):
                break
            os.close(lock_fd)
            lock_fd = None
            if time.monotonic() >= deadline:
                raise TimeoutError("Timeout adquiriendo lock OS Snowflake ELT.")
            time.sleep(0.01)
        yield
    finally:
        if lock_fd is not None:
            _release_os_lock(lock_fd)
            os.close(lock_fd)
        inproc.release()


def write_parquet_atomic(rows: list[dict[str, Any]], target_path: Path, schema: pa.Schema | None = None) -> Path:
    if not rows and schema is None:
        raise ValueError("Se requiere schema Arrow explícito al escribir Parquet vacío.")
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


def _read_manifest_version(manifest_path: Path) -> int:
    if not manifest_path.exists():
        return 0
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("El archivo manifest.json no contiene un objeto JSON válido.")
    return max(0, int(payload.get("version", 0)))


def _write_manifest_atomic(manifest_path: Path, payload: dict[str, Any]) -> Path:
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = manifest_path.with_name(f".{manifest_path.name}.{uuid.uuid4().hex[:10]}.tmp")
    try:
        raw = json.dumps(payload, indent=2, ensure_ascii=False)
        tmp_path.write_text(raw, encoding="utf-8")
        # Readback check para garantizar JSON íntegro antes del reemplazo atómico
        parsed = json.loads(tmp_path.read_text(encoding="utf-8"))
        if not isinstance(parsed, dict) or parsed.get("version") != payload.get("version"):
            raise IOError("Readback de manifest.json inconsistente.")
        os.replace(tmp_path, manifest_path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return manifest_path


def read_active_parquet_manifest(parquet_dir: Path) -> dict[str, Any]:
    """Lee el manifiesto Parquet activo publicado tras el commit ACID de SQLite."""
    manifest_path = safe_subpath(parquet_dir, MANIFEST_FILENAME)
    if not manifest_path.exists():
        raise FileNotFoundError(f"Manifiesto Parquet activo no encontrado en '{manifest_path}'.")
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("El archivo manifest.json activo es inválido.")
    return payload


def read_active_parquet_snapshot(parquet_dir: Path, layer: str = "silver") -> pa.Table:
    """Lee exclusivamente el snapshot Parquet apuntado por manifest.json ('silver' o 'gold')."""
    if layer not in ("silver", "gold"):
        raise ValueError(f"Capa Parquet inválida '{layer}': se esperaba 'silver' o 'gold'.")
    manifest = read_active_parquet_manifest(parquet_dir)
    key = "silver_parquet" if layer == "silver" else "gold_parquet"
    rel_path = str(manifest.get(key, "")).strip()
    if not rel_path:
        raise ValueError(f"manifest.json no contiene ruta activa para '{key}'.")
    parts = [p for p in Path(rel_path).parts if p not in ("", ".")]
    target = safe_subpath(parquet_dir, *parts)
    with target.open("rb") as fh:
        return pq.read_table(fh)


def run_stream_task_and_dynamic_table(
    db_path: Path,
    parquet_dir: Path,
    *,
    copy_result: CopyIntoResult,
    run_id: str,
    stream_name: str = "STR_RAW_ORDERS_CDC",
) -> CdcTransformResult:
    """Consume delta del Stream CDC (por offset), ejecuta Task MERGE -> Silver, refresca Dynamic Table Gold y WORM audit."""
    safe_run = validate_run_id(run_id)
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with _elt_lock(parquet_dir):
        manifest_path = safe_subpath(parquet_dir, MANIFEST_FILENAME)
        next_version = _read_manifest_version(manifest_path) + 1
        silver_filename = f"silver_orders_v{next_version}.parquet"
        gold_filename = f"dt_gold_daily_revenue_v{next_version}.parquet"
        silver_target = safe_subpath(parquet_dir, "silver", silver_filename)
        gold_target = safe_subpath(parquet_dir, "gold", gold_filename)

        with closing(open_snowflake_sim_db(db_path)) as conn:
            conn.row_factory = sqlite3.Row
            try:
                off_row = conn.execute(
                    "SELECT last_consumed_seq FROM stream_offsets WHERE stream_name = ?",
                    (stream_name,),
                ).fetchone()
                prev_offset = int(off_row["last_consumed_seq"]) if off_row else 0

                # SYSTEM$STREAM_HAS_DATA('STR_RAW_ORDERS_CDC')
                delta_rows = conn.execute(
                    """
                    SELECT stream_seq, order_id, order_date, updated_at_utc, region, currency,
                           status, quantity, unit_price, discount_amount, net_amount,
                           customer_email_hash, source_file, payload_sha256
                    FROM raw_orders_stream_log
                    WHERE stream_seq > ?
                    ORDER BY stream_seq ASC
                    """,
                    (prev_offset,),
                ).fetchall()

                stream_has_data = len(delta_rows) > 0
                new_offset = int(delta_rows[-1]["stream_seq"]) if stream_has_data else prev_offset

                # Task TSK_MERGE_SILVER_ORDERS: solo procesa cuando el stream tiene deltas nuevos
                if stream_has_data:
                    for dr in delta_rows:
                        conn.execute(
                            """
                            INSERT INTO silver_orders (
                                order_id, order_date, updated_at_utc, region, currency, status,
                                quantity, unit_price, discount_amount, net_amount,
                                customer_email_hash, source_file, payload_sha256
                            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(order_id) DO UPDATE SET
                                order_date = excluded.order_date,
                                updated_at_utc = excluded.updated_at_utc,
                                region = excluded.region,
                                currency = excluded.currency,
                                status = excluded.status,
                                quantity = excluded.quantity,
                                unit_price = excluded.unit_price,
                                discount_amount = excluded.discount_amount,
                                net_amount = excluded.net_amount,
                                customer_email_hash = excluded.customer_email_hash,
                                source_file = excluded.source_file,
                                payload_sha256 = excluded.payload_sha256
                            WHERE (excluded.updated_at_utc, excluded.payload_sha256)
                                >= (silver_orders.updated_at_utc, silver_orders.payload_sha256)
                            """,
                            (
                                dr["order_id"],
                                dr["order_date"],
                                dr["updated_at_utc"],
                                dr["region"],
                                dr["currency"],
                                dr["status"],
                                dr["quantity"],
                                dr["unit_price"],
                                dr["discount_amount"],
                                dr["net_amount"],
                                dr["customer_email_hash"],
                                dr["source_file"],
                                dr["payload_sha256"],
                            ),
                        )

                    # Avanzar offset del Stream CDC atómicamente con el MERGE
                    conn.execute(
                        """
                        INSERT INTO stream_offsets (stream_name, last_consumed_seq, updated_at_utc)
                        VALUES (?, ?, ?)
                        ON CONFLICT(stream_name) DO UPDATE SET
                            last_consumed_seq = excluded.last_consumed_seq,
                            updated_at_utc = excluded.updated_at_utc
                        """,
                        (stream_name, new_offset, now_utc),
                    )

                    # Dynamic Table DT_GOLD_DAILY_REVENUE refresh
                    conn.execute("DELETE FROM dt_gold_daily_revenue;")
                    conn.execute(
                        """
                        INSERT INTO dt_gold_daily_revenue (
                            order_date, region, currency, orders_count,
                            gross_revenue, avg_order_value, refreshed_at_utc
                        )
                        SELECT
                            order_date,
                            region,
                            currency,
                            COUNT(DISTINCT order_id),
                            ROUND(SUM(net_amount), 2),
                            ROUND(AVG(net_amount), 2),
                            ?
                        FROM silver_orders
                        WHERE status = 'COMPLETED'
                        GROUP BY order_date, region, currency
                        """,
                        (now_utc,),
                    )

                silver_list = [
                    dict(r)
                    for r in conn.execute(
                        """
                        SELECT order_id, order_date, updated_at_utc, region, currency, status,
                               quantity, unit_price, discount_amount, net_amount,
                               customer_email_hash, source_file, payload_sha256
                        FROM silver_orders
                        ORDER BY order_date ASC, order_id ASC
                        """
                    ).fetchall()
                ]
                gold_list = [
                    dict(r)
                    for r in conn.execute(
                        """
                        SELECT order_date, region, currency, orders_count,
                               gross_revenue, avg_order_value, refreshed_at_utc
                        FROM dt_gold_daily_revenue
                        ORDER BY order_date ASC, region ASC, currency ASC
                        """
                    ).fetchall()
                ]
                silver_total = float(
                    conn.execute(
                        "SELECT COALESCE(ROUND(SUM(net_amount), 2), 0.0) FROM silver_orders WHERE status = 'COMPLETED'"
                    ).fetchone()[0]
                )
                gold_total = float(
                    conn.execute(
                        "SELECT COALESCE(ROUND(SUM(gross_revenue), 2), 0.0) FROM dt_gold_daily_revenue"
                    ).fetchone()[0]
                )

                # Staging versionado de Parquet ANTES del commit SQLite; manifest.json solo se publica DESPUÉS del commit
                silver_pq = write_parquet_atomic(
                    silver_list,
                    silver_target,
                    schema=SILVER_PARQUET_SCHEMA,
                )
                gold_pq = write_parquet_atomic(
                    gold_list,
                    gold_target,
                    schema=GOLD_PARQUET_SCHEMA,
                )
                with gold_pq.open("rb") as fh:
                    gold_pq_rows = pq.read_table(fh).to_pylist()
                gold_pq_total = round(sum(float(r["gross_revenue"]) for r in gold_pq_rows), 2)

                recon_delta = round(max(abs(silver_total - gold_total), abs(gold_total - gold_pq_total)), 4)

                conn.execute(
                    """
                    INSERT INTO elt_audit_runs (
                        run_id, executed_utc, files_discovered, files_loaded, files_skipped,
                        rows_loaded_raw, rows_quarantined, cdc_rows_consumed,
                        silver_rows_total, gold_rows_total, reconciliation_delta
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        safe_run,
                        now_utc,
                        copy_result.files_discovered,
                        copy_result.files_loaded,
                        copy_result.files_skipped_manifest,
                        copy_result.rows_loaded_raw,
                        copy_result.rows_quarantined,
                        len(delta_rows),
                        len(silver_list),
                        len(gold_list),
                        recon_delta,
                    ),
                )
                conn.commit()
                conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except Exception:
                conn.rollback()
                silver_target.unlink(missing_ok=True)
                gold_target.unlink(missing_ok=True)
                raise

        # Publicación atómica de manifest.json ÚNICAMENTE después de que toda la transacción SQLite hizo commit
        _write_manifest_atomic(
            manifest_path,
            {
                "version": next_version,
                "run_id": safe_run,
                "published_at_utc": now_utc,
                "stream_offset": new_offset,
                "silver_parquet": f"silver/{silver_filename}",
                "gold_parquet": f"gold/{gold_filename}",
                "silver_rows": len(silver_list),
                "gold_rows": len(gold_list),
                "reconciliation_delta": recon_delta,
            },
        )

    return CdcTransformResult(
        stream_has_data=stream_has_data,
        previous_stream_offset=prev_offset,
        new_stream_offset=new_offset,
        cdc_rows_consumed=len(delta_rows),
        silver_rows_total=len(silver_list),
        gold_rows_total=len(gold_list),
        reconciliation_delta=recon_delta,
        silver_parquet_path=str(silver_pq),
        gold_parquet_path=str(gold_pq),
        manifest_path=str(manifest_path),
        parquet_version=next_version,
    )


def export_gold_csv(db_path: Path, out_path: Path) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    headers = ["order_date", "region", "currency", "orders_count", "gross_revenue", "avg_order_value"]
    with closing(open_snowflake_sim_db(db_path)) as conn:
        rows = conn.execute(
            """
            SELECT order_date, region, currency, orders_count, gross_revenue, avg_order_value
            FROM dt_gold_daily_revenue
            ORDER BY order_date ASC, region ASC, currency ASC
            """
        ).fetchall()
    with out_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(sanitize_csv_values_batch([str(v) for v in row]))
    return out_path
