"""Stage Discovery + Idempotent COPY INTO Manifest (SHA-256) + ON_ERROR='CONTINUE' Quarantine + Stream CDC Log."""

from __future__ import annotations

import csv
import hashlib
import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from .security import contains_pan_luhn, hash_pii_email, redact_pii_text

VALID_REGIONS = frozenset({"LATAM", "NA", "EMEA", "APAC"})
VALID_CURRENCIES = frozenset({"USD", "EUR", "ARS", "MXN"})
VALID_STATUSES = frozenset({"COMPLETED", "PENDING", "CANCELLED"})
MAX_MONETARY = Decimal("999999999999.99")

SNOWFLAKE_SIM_DDL = """
CREATE TABLE IF NOT EXISTS copy_load_manifest (
    file_name TEXT NOT NULL,
    file_sha256 TEXT NOT NULL,
    loaded_at_utc TEXT NOT NULL,
    rows_parsed INTEGER NOT NULL,
    rows_loaded INTEGER NOT NULL,
    rows_quarantined INTEGER NOT NULL,
    status TEXT NOT NULL,
    PRIMARY KEY (file_name, file_sha256)
);

CREATE TABLE IF NOT EXISTS raw_orders (
    raw_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    order_date TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    customer_email_hash TEXT NOT NULL,
    source_file TEXT NOT NULL,
    file_row_number INTEGER NOT NULL,
    payload_sha256 TEXT NOT NULL,
    ingested_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS quarantine_orders (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file TEXT NOT NULL,
    file_row_number INTEGER NOT NULL,
    error_reason TEXT NOT NULL,
    raw_payload_redacted TEXT NOT NULL,
    quarantined_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw_orders_stream_log (
    stream_seq INTEGER PRIMARY KEY AUTOINCREMENT,
    raw_seq INTEGER NOT NULL,
    metadata_action TEXT NOT NULL,
    order_id TEXT NOT NULL,
    order_date TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    customer_email_hash TEXT NOT NULL,
    source_file TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_offsets (
    stream_name TEXT PRIMARY KEY,
    last_consumed_seq INTEGER NOT NULL,
    updated_at_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_orders (
    order_id TEXT PRIMARY KEY,
    order_date TEXT NOT NULL,
    updated_at_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    status TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    unit_price REAL NOT NULL,
    discount_amount REAL NOT NULL,
    net_amount REAL NOT NULL,
    customer_email_hash TEXT NOT NULL,
    source_file TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dt_gold_daily_revenue (
    order_date TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    orders_count INTEGER NOT NULL,
    gross_revenue REAL NOT NULL,
    avg_order_value REAL NOT NULL,
    refreshed_at_utc TEXT NOT NULL,
    PRIMARY KEY (order_date, region, currency)
);

CREATE TABLE IF NOT EXISTS elt_audit_runs (
    run_id TEXT PRIMARY KEY,
    executed_utc TEXT NOT NULL,
    files_discovered INTEGER NOT NULL,
    files_loaded INTEGER NOT NULL,
    files_skipped INTEGER NOT NULL,
    rows_loaded_raw INTEGER NOT NULL,
    rows_quarantined INTEGER NOT NULL,
    cdc_rows_consumed INTEGER NOT NULL,
    silver_rows_total INTEGER NOT NULL,
    gold_rows_total INTEGER NOT NULL,
    reconciliation_delta REAL NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_elt_audit_no_update
BEFORE UPDATE ON elt_audit_runs
BEGIN
    SELECT RAISE(ABORT, 'elt_audit_runs es inmutable (WORM)');
END;

CREATE TRIGGER IF NOT EXISTS trg_elt_audit_no_delete
BEFORE DELETE ON elt_audit_runs
BEGIN
    SELECT RAISE(ABORT, 'elt_audit_runs es inmutable (WORM)');
END;
"""


@dataclass(frozen=True)
class CopyIntoResult:
    files_discovered: int
    files_loaded: int
    files_skipped_manifest: int
    rows_parsed: int
    rows_loaded_raw: int
    rows_quarantined: int
    loaded_files: list[str]
    skipped_files: list[str]


def open_snowflake_sim_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(db_path), timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    conn.executescript(SNOWFLAKE_SIM_DDL)
    return conn


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _parse_money(raw: Any, *, allow_zero: bool = False) -> Decimal:
    try:
        dec = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError) as exc:
        raise ValueError(f"Monto inválido: {raw!r}") from exc
    if not dec.is_finite() or dec > MAX_MONETARY:
        raise ValueError(f"Monto fuera de rango: {raw!r}")
    if allow_zero:
        if dec < Decimal("0"):
            raise ValueError(f"Descuento negativo: {raw!r}")
    else:
        if dec <= Decimal("0"):
            raise ValueError(f"Precio <= 0: {raw!r}")
    q = dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    if dec != q:
        raise ValueError(f"Precisión sub-centavo rechazada: {raw!r}")
    return q


def _normalize_utc_micro(raw_ts: str) -> str:
    cleaned = raw_ts.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(cleaned)
    dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _iter_stage_rows(file_path: Path) -> list[tuple[int, dict[str, Any]]]:
    rows: list[tuple[int, dict[str, Any]]] = []
    if file_path.suffix.lower() == ".csv":
        with file_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for idx, row in enumerate(reader, start=2):
                rows.append((idx, dict(row)))
    elif file_path.suffix.lower() == ".jsonl":
        with file_path.open("r", encoding="utf-8") as fh:
            for idx, line in enumerate(fh, start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError:
                    rows.append((idx, {"__malformed_json__": stripped}))
                else:
                    if not isinstance(parsed, dict):
                        rows.append((idx, {"__json_not_object__": stripped}))
                    else:
                        rows.append((idx, parsed))
    return rows


def discover_stage_files(stage_dir: Path) -> list[Path]:
    if not stage_dir.exists():
        return []
    return sorted(
        p for p in stage_dir.iterdir() if p.is_file() and p.suffix.lower() in (".csv", ".jsonl")
    )


def execute_copy_into(stage_dir: Path, db_path: Path) -> CopyIntoResult:
    """Simula COPY INTO con manifest SHA-256 idempotente, ON_ERROR='CONTINUE' y escritura en Stream CDC."""
    files = discover_stage_files(stage_dir)
    loaded_files: list[str] = []
    skipped_files: list[str] = []
    total_parsed = 0
    total_loaded = 0
    total_quarantined = 0
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with closing(open_snowflake_sim_db(db_path)) as conn:
        for fp in files:
            file_hash = _sha256_file(fp)
            already = conn.execute(
                "SELECT 1 FROM copy_load_manifest WHERE file_name = ? AND file_sha256 = ? AND status = 'LOADED'",
                (fp.name, file_hash),
            ).fetchone()
            if already is not None:
                skipped_files.append(fp.name)
                continue

            file_rows = _iter_stage_rows(fp)
            file_loaded = 0
            file_quarantined = 0

            for line_no, raw in file_rows:
                total_parsed += 1
                if not isinstance(raw, dict):
                    raw_json = json.dumps(raw, sort_keys=True, default=str)
                    conn.execute(
                        """
                        INSERT INTO quarantine_orders (
                            source_file, file_row_number, error_reason, raw_payload_redacted, quarantined_at_utc
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (fp.name, line_no, "JSON_NOT_OBJECT", redact_pii_text(raw_json), now_utc),
                    )
                    file_quarantined += 1
                    total_quarantined += 1
                    continue

                raw_json = json.dumps(raw, sort_keys=True, default=str)
                if "__malformed_json__" in raw or "__json_not_object__" in raw or contains_pan_luhn(raw_json):
                    if "__malformed_json__" in raw:
                        reason = "MALFORMED_JSON"
                        payload_to_redact = str(raw["__malformed_json__"])
                    elif "__json_not_object__" in raw:
                        reason = "JSON_NOT_OBJECT"
                        payload_to_redact = str(raw["__json_not_object__"])
                    else:
                        reason = "PAN_DETECTED_LUHN"
                        payload_to_redact = raw_json
                    conn.execute(
                        """
                        INSERT INTO quarantine_orders (
                            source_file, file_row_number, error_reason, raw_payload_redacted, quarantined_at_utc
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (fp.name, line_no, reason, redact_pii_text(payload_to_redact), now_utc),
                    )
                    file_quarantined += 1
                    total_quarantined += 1
                    continue

                try:
                    order_id = str(raw["order_id"]).strip()
                    order_date = str(raw["order_date"]).strip()
                    datetime.strptime(order_date, "%Y-%m-%d")
                    updated_at_utc = _normalize_utc_micro(str(raw["updated_at_utc"]))
                    region = str(raw["region"]).strip().upper()
                    currency = str(raw["currency"]).strip().upper()
                    status = str(raw["status"]).strip().upper()
                    if not order_id or region not in VALID_REGIONS or currency not in VALID_CURRENCIES or status not in VALID_STATUSES:
                        raise ValueError("Campo categórico u order_id inválido")
                    qty = int(str(raw["quantity"]).strip())
                    if qty <= 0 or qty > 100000:
                        raise ValueError("quantity fuera de rango")
                    unit_price = _parse_money(raw["unit_price"], allow_zero=False)
                    discount = _parse_money(raw["discount_amount"], allow_zero=True)
                    gross = (unit_price * Decimal(qty)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    net = (gross - discount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                    if net < Decimal("0.00"):
                        raise ValueError("net_amount negativo")
                    email_raw = str(raw["customer_email"]).strip()
                    if "@" not in email_raw:
                        raise ValueError("customer_email inválido")
                    email_hash = hash_pii_email(email_raw)
                except (KeyError, ValueError, TypeError) as exc:
                    conn.execute(
                        """
                        INSERT INTO quarantine_orders (
                            source_file, file_row_number, error_reason, raw_payload_redacted, quarantined_at_utc
                        ) VALUES (?, ?, ?, ?, ?)
                        """,
                        (fp.name, line_no, f"ON_ERROR_CONTINUE: {exc}", redact_pii_text(raw_json), now_utc),
                    )
                    file_quarantined += 1
                    total_quarantined += 1
                    continue

                payload_sha = hashlib.sha256(
                    json.dumps(
                        {
                            "order_id": order_id,
                            "order_date": order_date,
                            "updated_at_utc": updated_at_utc,
                            "region": region,
                            "currency": currency,
                            "status": status,
                            "quantity": qty,
                            "unit_price": str(unit_price),
                            "discount_amount": str(discount),
                            "net_amount": str(net),
                            "customer_email_hash": email_hash,
                        },
                        sort_keys=True,
                    ).encode("utf-8")
                ).hexdigest()

                cur = conn.execute(
                    """
                    INSERT INTO raw_orders (
                        order_id, order_date, updated_at_utc, region, currency, status,
                        quantity, unit_price, discount_amount, net_amount, customer_email_hash,
                        source_file, file_row_number, payload_sha256, ingested_at_utc
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        order_id,
                        order_date,
                        updated_at_utc,
                        region,
                        currency,
                        status,
                        qty,
                        float(unit_price),
                        float(discount),
                        float(net),
                        email_hash,
                        fp.name,
                        line_no,
                        payload_sha,
                        now_utc,
                    ),
                )
                raw_seq = int(cur.lastrowid or 0)
                conn.execute(
                    """
                    INSERT INTO raw_orders_stream_log (
                        raw_seq, metadata_action, order_id, order_date, updated_at_utc,
                        region, currency, status, quantity, unit_price, discount_amount,
                        net_amount, customer_email_hash, source_file, payload_sha256
                    ) VALUES (?, 'INSERT', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        raw_seq,
                        order_id,
                        order_date,
                        updated_at_utc,
                        region,
                        currency,
                        status,
                        qty,
                        float(unit_price),
                        float(discount),
                        float(net),
                        email_hash,
                        fp.name,
                        payload_sha,
                    ),
                )
                file_loaded += 1
                total_loaded += 1

            conn.execute(
                """
                INSERT INTO copy_load_manifest (
                    file_name, file_sha256, loaded_at_utc, rows_parsed, rows_loaded, rows_quarantined, status
                ) VALUES (?, ?, ?, ?, ?, ?, 'LOADED')
                """,
                (fp.name, file_hash, now_utc, len(file_rows), file_loaded, file_quarantined),
            )
            loaded_files.append(fp.name)

        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    return CopyIntoResult(
        files_discovered=len(files),
        files_loaded=len(loaded_files),
        files_skipped_manifest=len(skipped_files),
        rows_parsed=total_parsed,
        rows_loaded_raw=total_loaded,
        rows_quarantined=total_quarantined,
        loaded_files=loaded_files,
        skipped_files=skipped_files,
    )
