"""Consumidor y procesador streaming con DLQ, reintentos, deduplicación, ventanas tumbling y alertas."""

from __future__ import annotations

import csv
import sqlite3
import time
import uuid
from collections import defaultdict
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Callable

from .broker import BrokerMessage, InMemoryPartitionedBroker, StreamBroker
from .config import StreamingConfig
from .logger import get_logger
from .schema import (
    CURRENCY_SCALES,
    EventValidationError,
    ValidatedOrderEvent,
    currency_quantum,
    parse_and_validate_event,
)
from .security import (
    dumps_json_bytes,
    redact_pii_payload,
    rust_acceleration_status,
    sanitize_csv_values_batch,
    validate_run_id,
)

logger = get_logger(__name__)

SQLITE_SINK_SCHEMA = """
CREATE TABLE IF NOT EXISTS events_processed (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT NOT NULL,
    customer_id TEXT NOT NULL,
    store_id TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount REAL NOT NULL,
    event_ts TEXT NOT NULL,
    window_start_utc TEXT NOT NULL,
    is_late INTEGER NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    ingested_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS window_metrics_1m (
    window_start_utc TEXT NOT NULL,
    region TEXT NOT NULL,
    currency TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    total_amount REAL NOT NULL,
    late_events INTEGER NOT NULL,
    PRIMARY KEY (window_start_utc, region, currency)
);

CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id INTEGER NOT NULL,
    error_reason TEXT NOT NULL,
    raw_payload TEXT NOT NULL,
    failed_utc TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS stream_runs (
    run_id TEXT PRIMARY KEY,
    started_utc TEXT NOT NULL,
    consumed INTEGER NOT NULL,
    processed_unique INTEGER NOT NULL,
    duplicates_skipped INTEGER NOT NULL,
    dlq_routed INTEGER NOT NULL,
    late_accepted INTEGER NOT NULL,
    late_dropped INTEGER NOT NULL,
    retries_executed INTEGER NOT NULL,
    throughput_eps REAL NOT NULL,
    latency_p95_ms REAL NOT NULL
);
"""


@dataclass(frozen=True)
class LatencyMetrics:
    p50_ms: float
    p95_ms: float
    p99_ms: float
    max_ms: float


@dataclass(frozen=True)
class StreamProcessingReport:
    run_id: str
    broker_mode: str
    sink_mode: str
    messages_consumed: int
    events_processed_unique: int
    duplicates_skipped: int
    dlq_routed: int
    late_events_accepted: int
    late_events_dropped: int
    retries_executed: int
    windows_materialized: int
    alerts_emitted: list[str]
    error_rate_pct: float
    throughput_eps: float
    latency: LatencyMetrics
    partition_distribution: list[int]
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


def _percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return round(sorted_vals[idx], 3)


def _window_start(event_ts: datetime, window_size_seconds: int) -> str:
    epoch = int(event_ts.timestamp())
    floored = (epoch // window_size_seconds) * window_size_seconds
    return datetime.fromtimestamp(floored, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _export_dlq_csv(rows: list[dict[str, str]], quarantine_dir: Path, run_id: str) -> Path:
    safe_id = validate_run_id(run_id)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = (quarantine_dir / f"stream_dlq_{safe_id}.csv").resolve()
    if not out_path.is_relative_to(quarantine_dir.resolve()):
        raise ValueError("Path Traversal detectado en ruta de cuarentena DLQ.")

    fieldnames = ["run_id", "partition_id", "offset_id", "error_reason", "raw_payload"]
    seen: set[tuple[str, ...]] = set()
    unique_rows: list[dict[str, str]] = []
    for r in rows:
        key = (r["error_reason"], r["raw_payload"])
        if key not in seen:
            seen.add(key)
            unique_rows.append(r)

    safe_cols: dict[str, list[str]] = {}
    for col in fieldnames:
        raw_vals = [str(r.get(col, "")) for r in unique_rows]
        safe_cols[col] = sanitize_csv_values_batch(raw_vals)

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def _write_with_retries(
    write_fn: Callable[[], bool],
    max_retries: int,
    retry_backoff_ms: int,
) -> tuple[bool, int]:
    """Ejecuta una escritura con reintentos acotados y backoff exponencial ante fallos transitorios."""
    retries = 0
    for attempt in range(max_retries + 1):
        try:
            inserted = write_fn()
            return inserted, retries
        except sqlite3.OperationalError:
            if attempt >= max_retries:
                raise
            retries += 1
            if retry_backoff_ms > 0:
                time.sleep((retry_backoff_ms / 1000.0) * (2 ** attempt))
    return False, retries


def _consume_to_bigquery(
    broker: StreamBroker,
    config: StreamingConfig,
    batch_size: int = 200,
) -> StreamProcessingReport:
    """Consume eventos y los inserta vía BigQuery Streaming Inserts (`insert_rows_json`) con deduplicación."""
    try:
        from google.cloud import bigquery
    except ImportError as exc:
        raise RuntimeError(
            "SINK_MODE='bigquery' requiere instalar `pip install -e .[gcp]` (google-cloud-bigquery / apache-beam[gcp]) "
            "o desplegar el pipeline Apache Beam/Dataflow en GCP (ver README.md). Sin fallback silencioso a SQLite."
        ) from exc

    run_id = str(uuid.uuid4())
    t0 = time.perf_counter()
    latencies_ms: list[float] = []
    dlq_export_rows: list[dict[str, str]] = []
    alerts: list[str] = []

    consumed = processed_unique = duplicates_skipped = dlq_routed = late_accepted = late_dropped = 0
    seen_event_ids: set[str] = set()
    partition_max_ts: dict[int, datetime] = {}
    windows_touched: set[tuple[str, str, str]] = set()

    bq_client = bigquery.Client(project=config.gcp.project_id, location=config.gcp.bq_location)
    events_tbl = f"{config.gcp.project_id}.{config.gcp.bq_dataset}.{config.gcp.bq_events_table}"
    windows_tbl = f"{config.gcp.project_id}.{config.gcp.bq_dataset}.{config.gcp.bq_windows_table}"
    dlq_tbl = f"{config.gcp.project_id}.{config.gcp.bq_dataset}.{config.gcp.bq_dlq_table}"

    while True:
        messages = broker.poll(config.active_main_topic, max_messages=batch_size)
        if not messages:
            break

        valid_rows: list[dict[str, Any]] = []
        valid_row_ids: list[str] = []
        dlq_bq_rows: list[dict[str, Any]] = []
        batch_window_agg: dict[tuple[str, str, str], list[Any]] = defaultdict(lambda: [0, Decimal("0"), 0])

        for msg in messages:
            consumed += 1
            proc_start_ns = time.perf_counter_ns()
            now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

            try:
                event = parse_and_validate_event(msg.payload, max_event_bytes=config.max_event_bytes)
            except EventValidationError as exc:
                dlq_routed += 1
                reason = str(exc)
                raw_text = redact_pii_payload(msg.payload.decode("utf-8", errors="replace")[:500])
                broker.publish(
                    config.active_dlq_topic,
                    msg.partition_key,
                    dumps_json_bytes({"run_id": run_id, "error_reason": reason, "raw_payload": raw_text}),
                )
                dlq_bq_rows.append({"error_reason": reason, "raw_payload": raw_text, "failed_utc": now_utc})
                dlq_export_rows.append(
                    {
                        "run_id": run_id,
                        "partition_id": str(msg.partition),
                        "offset_id": str(msg.offset),
                        "error_reason": reason,
                        "raw_payload": raw_text,
                    }
                )
                latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                continue

            if event.event_id in seen_event_ids:
                duplicates_skipped += 1
                latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                continue

            is_late = 0
            part_wm = partition_max_ts.get(msg.partition)
            if part_wm is None or event.event_ts > part_wm:
                partition_max_ts[msg.partition] = event.event_ts
            else:
                lag = (part_wm - event.event_ts).total_seconds()
                if lag > config.allowed_lateness_seconds:
                    late_dropped += 1
                    dlq_routed += 1
                    reason = f"late_event_beyond_watermark ({lag:.1f}s > {config.allowed_lateness_seconds}s)"
                    broker.publish(
                        config.active_dlq_topic,
                        event.store_id,
                        dumps_json_bytes({"event_id": event.event_id, "error_reason": reason}),
                    )
                    dlq_bq_rows.append({"error_reason": reason, "raw_payload": event.event_id, "failed_utc": now_utc})
                    dlq_export_rows.append(
                        {
                            "run_id": run_id,
                            "partition_id": str(msg.partition),
                            "offset_id": str(msg.offset),
                            "error_reason": reason,
                            "raw_payload": event.event_id,
                        }
                    )
                    latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                    continue
                elif lag >= config.window_size_seconds:
                    is_late = 1

            seen_event_ids.add(event.event_id)
            processed_unique += 1
            if is_late:
                late_accepted += 1
            win_start = _window_start(event.event_ts, config.window_size_seconds)
            win_key = (win_start, event.region, event.currency)
            bucket = batch_window_agg[win_key]
            bucket[0] += 1
            bucket[1] += event.amount
            bucket[2] += is_late
            windows_touched.add(win_key)

            valid_rows.append(
                {
                    "event_id": event.event_id,
                    "event_type": event.event_type,
                    "order_id": event.order_id,
                    "customer_id": event.customer_id,
                    "store_id": event.store_id,
                    "region": event.region,
                    "currency": event.currency,
                    "amount": float(event.amount),
                    "event_ts": event.event_ts_iso,
                    "window_start_utc": win_start,
                    "ingested_utc": now_utc,
                }
            )
            valid_row_ids.append(event.event_id)
            latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)

        if valid_rows:
            errs = bq_client.insert_rows_json(events_tbl, valid_rows, row_ids=valid_row_ids)
            if errs:
                raise RuntimeError(f"Errores en BigQuery insert_rows_json ({events_tbl}): {errs[:3]}")
        if dlq_bq_rows:
            errs = bq_client.insert_rows_json(dlq_tbl, dlq_bq_rows)
            if errs:
                logger.warning("Errores parciales insertando DLQ en BigQuery: %s", errs[:3])
        if batch_window_agg:
            emitted_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
            win_rows = [
                {
                    "window_start_utc": w_start,
                    "region": region,
                    "currency": currency,
                    "event_count": int(cnt),
                    "total_amount": float(amt.quantize(currency_quantum(currency), rounding=ROUND_HALF_UP)),
                    "window_emitted_utc": emitted_utc,
                }
                for (w_start, region, currency), (cnt, amt, _late) in batch_window_agg.items()
            ]
            errs = bq_client.insert_rows_json(windows_tbl, win_rows)
            if errs:
                raise RuntimeError(f"Errores en BigQuery insert_rows_json ({windows_tbl}): {errs[:3]}")
        # Confirmar offsets/ACKs SOLO después de persistir eventos, DLQ y métricas de ventanas
        broker.commit()

    if dlq_export_rows:
        _export_dlq_csv(dlq_export_rows, config.quarantine_dir, run_id)

    elapsed_sec = max(time.perf_counter() - t0, 1e-6)
    sorted_lat = sorted(latencies_ms)
    error_rate = (dlq_routed / consumed) if consumed > 0 else 0.0
    if error_rate > config.error_rate_alert_threshold:
        alerts.append(f"HIGH_ERROR_RATE: {error_rate * 100:.2f}% > {config.error_rate_alert_threshold * 100:.1f}%")
    return StreamProcessingReport(
        run_id=run_id,
        broker_mode=config.broker_mode,
        sink_mode=config.sink_mode,
        messages_consumed=consumed,
        events_processed_unique=processed_unique,
        duplicates_skipped=duplicates_skipped,
        dlq_routed=dlq_routed,
        late_events_accepted=late_accepted,
        late_events_dropped=late_dropped,
        retries_executed=0,
        windows_materialized=len(windows_touched),
        alerts_emitted=alerts,
        error_rate_pct=round(error_rate * 100.0, 2),
        throughput_eps=round(consumed / elapsed_sec, 1),
        latency=LatencyMetrics(
            p50_ms=_percentile(sorted_lat, 50),
            p95_ms=_percentile(sorted_lat, 95),
            p99_ms=_percentile(sorted_lat, 99),
            max_ms=round(max(sorted_lat), 3) if sorted_lat else 0.0,
        ),
        partition_distribution=(
            broker.partition_distribution(config.active_main_topic)
            if isinstance(broker, InMemoryPartitionedBroker)
            else []
        ),
    )


def consume_and_process_stream(
    broker: StreamBroker,
    config: StreamingConfig,
    batch_size: int = 200,
    transient_fail_once_fn: Callable[[ValidatedOrderEvent], None] | None = None,
) -> StreamProcessingReport:
    """Consume eventos continuamente hasta vaciar el topic, validando, deduplicando y agregando ventanas."""
    if config.sink_mode == "bigquery":
        return _consume_to_bigquery(broker=broker, config=config, batch_size=batch_size)

    run_id = str(uuid.uuid4())
    started_utc = datetime.now(timezone.utc).isoformat()
    config.local_db_path.parent.mkdir(parents=True, exist_ok=True)

    t0 = time.perf_counter()
    latencies_ms: list[float] = []
    dlq_export_rows: list[dict[str, str]] = []
    alerts: list[str] = []

    consumed = 0
    processed_unique = 0
    duplicates_skipped = 0
    dlq_routed = 0
    late_accepted = 0
    late_dropped = 0
    retries_executed = 0

    partition_max_ts: dict[int, datetime] = {}
    windows_touched: set[tuple[str, str, str]] = set()

    with closing(sqlite3.connect(config.local_db_path, timeout=30.0)) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.executescript(SQLITE_SINK_SCHEMA)
        seen_event_ids: set[str] = {
            row[0] for row in conn.execute("SELECT event_id FROM events_processed").fetchall()
        }

        while True:
            messages: list[BrokerMessage] = broker.poll(config.active_main_topic, max_messages=batch_size)
            if not messages:
                break

            batch_window_agg: dict[tuple[str, str, str], list[Any]] = defaultdict(
                lambda: [0, Decimal("0"), 0]
            )

            for msg in messages:
                consumed += 1
                proc_start_ns = time.perf_counter_ns()
                now_utc = datetime.now(timezone.utc).isoformat()

                # 1. Validación estricta del contrato de evento
                try:
                    event = parse_and_validate_event(msg.payload, max_event_bytes=config.max_event_bytes)
                except EventValidationError as exc:
                    dlq_routed += 1
                    reason = str(exc)
                    raw_text = redact_pii_payload(msg.payload.decode("utf-8", errors="replace")[:500])
                    dlq_payload = dumps_json_bytes(
                        {
                            "run_id": run_id,
                            "source_topic": msg.topic,
                            "partition": msg.partition,
                            "offset": msg.offset,
                            "error_reason": reason,
                            "raw_payload": raw_text,
                        }
                    )
                    broker.publish(config.active_dlq_topic, msg.partition_key, dlq_payload)
                    conn.execute(
                        """
                        INSERT INTO dlq_events (run_id, topic, partition_id, offset_id, error_reason, raw_payload, failed_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (run_id, msg.topic, msg.partition, msg.offset, reason, raw_text, now_utc),
                    )
                    dlq_export_rows.append(
                        {
                            "run_id": run_id,
                            "partition_id": str(msg.partition),
                            "offset_id": str(msg.offset),
                            "error_reason": reason,
                            "raw_payload": raw_text,
                        }
                    )
                    latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                    continue

                # 2. Deduplicación previa al watermark (evita enviar replays duplicados tardíos a DLQ)
                if event.event_id in seen_event_ids:
                    duplicates_skipped += 1
                    latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                    continue

                # 3. Control de Watermark por partición y Allowed Lateness (Event-Time)
                is_late = 0
                part_wm = partition_max_ts.get(msg.partition)
                if part_wm is None or event.event_ts > part_wm:
                    partition_max_ts[msg.partition] = event.event_ts
                else:
                    lag_seconds = (part_wm - event.event_ts).total_seconds()
                    if lag_seconds > config.allowed_lateness_seconds:
                        late_dropped += 1
                        dlq_routed += 1
                        reason = f"late_event_beyond_watermark ({lag_seconds:.1f}s > {config.allowed_lateness_seconds}s)"
                        broker.publish(
                            config.active_dlq_topic,
                            event.store_id,
                            dumps_json_bytes({"event_id": event.event_id, "error_reason": reason}),
                        )
                        conn.execute(
                            """
                            INSERT INTO dlq_events (run_id, topic, partition_id, offset_id, error_reason, raw_payload, failed_utc)
                            VALUES (?, ?, ?, ?, ?, ?, ?)
                            """,
                            (run_id, msg.topic, msg.partition, msg.offset, reason, event.event_id, now_utc),
                        )
                        dlq_export_rows.append(
                            {
                                "run_id": run_id,
                                "partition_id": str(msg.partition),
                                "offset_id": str(msg.offset),
                                "error_reason": reason,
                                "raw_payload": event.event_id,
                            }
                        )
                        latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                        continue
                    elif lag_seconds >= config.window_size_seconds:
                        is_late = 1

                win_start = _window_start(event.event_ts, config.window_size_seconds)

                # 3. Escritura idempotente con reintentos ante fallos transitorios
                def _insert_event() -> bool:
                    if transient_fail_once_fn is not None:
                        transient_fail_once_fn(event)
                    cur = conn.execute(
                        """
                        INSERT INTO events_processed (
                            event_id, event_type, order_id, customer_id, store_id, region,
                            currency, amount, event_ts, window_start_utc, is_late,
                            partition_id, offset_id, ingested_utc
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        ON CONFLICT(event_id) DO NOTHING
                        """,
                        (
                            event.event_id,
                            event.event_type,
                            event.order_id,
                            event.customer_id,
                            event.store_id,
                            event.region,
                            event.currency,
                            float(event.amount),
                            event.event_ts_iso,
                            win_start,
                            is_late,
                            msg.partition,
                            msg.offset,
                            now_utc,
                        ),
                    )
                    return cur.rowcount == 1

                try:
                    inserted, used_retries = _write_with_retries(
                        _insert_event,
                        max_retries=config.max_retries,
                        retry_backoff_ms=config.retry_backoff_ms,
                    )
                    retries_executed += used_retries
                except sqlite3.OperationalError as exc:
                    dlq_routed += 1
                    reason = f"sink_retries_exhausted: {exc}"
                    broker.publish(config.active_dlq_topic, event.store_id, msg.payload)
                    conn.execute(
                        """
                        INSERT INTO dlq_events (run_id, topic, partition_id, offset_id, error_reason, raw_payload, failed_utc)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (run_id, msg.topic, msg.partition, msg.offset, reason, event.event_id, now_utc),
                    )
                    dlq_export_rows.append(
                        {
                            "run_id": run_id,
                            "partition_id": str(msg.partition),
                            "offset_id": str(msg.offset),
                            "error_reason": reason,
                            "raw_payload": event.event_id,
                        }
                    )
                    latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)
                    continue

                if inserted:
                    seen_event_ids.add(event.event_id)
                    processed_unique += 1
                    if is_late:
                        late_accepted += 1
                    win_key = (win_start, event.region, event.currency)
                    bucket = batch_window_agg[win_key]
                    bucket[0] += 1
                    bucket[1] += event.amount
                    bucket[2] += is_late
                    windows_touched.add(win_key)
                else:
                    duplicates_skipped += 1

                latencies_ms.append((time.perf_counter_ns() - proc_start_ns) / 1_000_000.0)

            # Materializar métricas de ventanas tumbling (agrupadas por ventana, región y moneda)
            # en la MISMA transacción atómica que events_processed, ANTES de confirmar al broker.
            for (w_start, region, currency), (cnt, amt, late_cnt) in batch_window_agg.items():
                scale = CURRENCY_SCALES.get(currency, 2)
                quantized_total = float(amt.quantize(currency_quantum(currency), rounding=ROUND_HALF_UP))
                conn.execute(
                    """
                    INSERT INTO window_metrics_1m (window_start_utc, region, currency, event_count, total_amount, late_events)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(window_start_utc, region, currency) DO UPDATE SET
                        event_count = window_metrics_1m.event_count + excluded.event_count,
                        total_amount = ROUND(window_metrics_1m.total_amount + excluded.total_amount, ?),
                        late_events = window_metrics_1m.late_events + excluded.late_events
                    """,
                    (w_start, region, currency, int(cnt), quantized_total, int(late_cnt), scale),
                )

            conn.commit()
            broker.commit()

        elapsed_sec = max(time.perf_counter() - t0, 1e-6)
        throughput_eps = round(consumed / elapsed_sec, 1)
        sorted_lat = sorted(latencies_ms)
        lat_metrics = LatencyMetrics(
            p50_ms=_percentile(sorted_lat, 50),
            p95_ms=_percentile(sorted_lat, 95),
            p99_ms=_percentile(sorted_lat, 99),
            max_ms=round(max(sorted_lat), 3) if sorted_lat else 0.0,
        )
        error_rate = (dlq_routed / consumed) if consumed > 0 else 0.0

        # Alertas operativas en tiempo real
        alerts_target = config.active_dlq_topic if config.broker_mode == "pubsub" else config.alerts_topic
        if error_rate > config.error_rate_alert_threshold:
            msg_alert = f"HIGH_ERROR_RATE: {error_rate * 100:.2f}% > {config.error_rate_alert_threshold * 100:.1f}%"
            alerts.append(msg_alert)
            broker.publish(alerts_target, "ops", msg_alert.encode("utf-8"))
        if late_dropped > 0:
            msg_alert = f"LATE_EVENTS_DROPPED: {late_dropped} eventos superaron allowed_lateness={config.allowed_lateness_seconds}s"
            alerts.append(msg_alert)
            broker.publish(alerts_target, "ops", msg_alert.encode("utf-8"))

        conn.execute(
            """
            INSERT INTO stream_runs (
                run_id, started_utc, consumed, processed_unique, duplicates_skipped,
                dlq_routed, late_accepted, late_dropped, retries_executed,
                throughput_eps, latency_p95_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                started_utc,
                consumed,
                processed_unique,
                duplicates_skipped,
                dlq_routed,
                late_accepted,
                late_dropped,
                retries_executed,
                throughput_eps,
                lat_metrics.p95_ms,
            ),
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    if dlq_export_rows:
        q_file = _export_dlq_csv(dlq_export_rows, config.quarantine_dir, run_id)
        logger.warning("Mensajes DLQ exportados y sanitizados (%d): %s", len(dlq_export_rows), q_file)

    part_dist = (
        broker.partition_distribution(config.active_main_topic)
        if isinstance(broker, InMemoryPartitionedBroker)
        else []
    )

    logger.info(
        "Streaming completado | consumidos=%d | únicos=%d | dup=%d | dlq=%d | late=%d/%d | "
        "throughput=%.1f ev/s | p95=%.3fms",
        consumed,
        processed_unique,
        duplicates_skipped,
        dlq_routed,
        late_accepted,
        late_dropped,
        throughput_eps,
        lat_metrics.p95_ms,
    )

    return StreamProcessingReport(
        run_id=run_id,
        broker_mode=config.broker_mode,
        sink_mode=config.sink_mode,
        messages_consumed=consumed,
        events_processed_unique=processed_unique,
        duplicates_skipped=duplicates_skipped,
        dlq_routed=dlq_routed,
        late_events_accepted=late_accepted,
        late_events_dropped=late_dropped,
        retries_executed=retries_executed,
        windows_materialized=len(windows_touched),
        alerts_emitted=alerts,
        error_rate_pct=round(error_rate * 100.0, 2),
        throughput_eps=throughput_eps,
        latency=lat_metrics,
        partition_distribution=part_dist,
    )
