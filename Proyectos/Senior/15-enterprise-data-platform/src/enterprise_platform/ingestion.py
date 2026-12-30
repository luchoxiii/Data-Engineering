"""Ingesta heterogénea Batch + Streaming con contratos estrictos, watermark post-validación, anti-PAN, DLQ y latencia por evento."""

from __future__ import annotations

import dataclasses
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from .security import contains_pan_card, hash_pii, mask_email

VALID_REGIONS: frozenset[str] = frozenset({"LATAM", "NA", "EMEA", "APAC"})
VALID_CURRENCIES: frozenset[str] = frozenset({"USD", "EUR", "ARS", "MXN"})
VALID_CHANNELS: frozenset[str] = frozenset({"web", "mobile", "pos", "b2b"})
VALID_STATUSES: frozenset[str] = frozenset({"COMPLETED", "CANCELLED", "REFUNDED"})
MAX_DEC_AMOUNT = Decimal("999999999999.99")  # previene desbordamiento DECIMAL(14,2)
MAX_INT64 = (1 << 63) - 1  # límite compatible con INTEGER de SQLite y int64 Arrow/Parquet
STRICT_INT_RE = re.compile(r"^[+-]?\d+$")


@dataclass(frozen=True)
class CleanEvent:
    event_id: str
    order_id: str
    event_timestamp_utc: str
    event_date: str
    window_start_utc: str
    region: str
    currency: str
    channel: str
    status: str
    quantity: int
    unit_price: float
    discount_amount: float
    net_amount: float
    customer_id_hash: str
    customer_email_masked: str
    ingestion_source: str  # "batch" | "stream"
    partition_id: int
    is_late_event: bool
    payload_sha256: str = ""


@dataclass(frozen=True)
class DlqRecord:
    raw_event_id: str
    ingestion_source: str
    reason: str
    raw_payload: dict[str, Any]


@dataclass(frozen=True)
class IngestionResult:
    bronze_records: list[dict[str, Any]]
    silver_events: list[CleanEvent]
    dlq_records: list[DlqRecord]
    duplicates_removed: int
    late_events_accepted: int
    watermark_utc: str | None
    event_latencies_ms: list[float] = field(default_factory=list)
    stream_watermark_utc: str | None = None
    batch_watermark_utc: str | None = None


def _parse_utc(raw_ts: str) -> datetime:
    cleaned = raw_ts.strip().replace("Z", "+00:00")
    dt = datetime.fromisoformat(cleaned)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def _floor_5m_window(dt: datetime) -> str:
    minute = (dt.minute // 5) * 5
    return dt.replace(minute=minute, second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_strict_integer(raw: Any) -> int:
    """Rechaza booleanos, floats fraccionarios (ej. 1.9) y cadenas no enteras."""
    if isinstance(raw, bool) or raw is None:
        raise ValueError("non_integer_quantity")
    if isinstance(raw, int):
        return raw
    if isinstance(raw, float):
        if raw.is_integer():
            return int(raw)
        raise ValueError("non_integer_quantity")
    if isinstance(raw, Decimal):
        if raw.is_finite() and raw == raw.to_integral_value():
            return int(raw)
        raise ValueError("non_integer_quantity")
    if isinstance(raw, str):
        s = raw.strip()
        if STRICT_INT_RE.match(s):
            return int(s)
        raise ValueError("non_integer_quantity")
    raise ValueError("non_integer_quantity")


def _parse_bounded_decimal(raw: Any) -> Decimal:
    """Parsea Decimal validando finitud y límites ANTES de cuantizar (bloquea NaN, Infinity, 1e999)."""
    if isinstance(raw, bool) or raw is None:
        raise ValueError("invalid_decimal")
    raw_str = str(raw).strip()
    if not raw_str:
        raise ValueError("empty_decimal")
    try:
        dec = Decimal(raw_str)
    except InvalidOperation as exc:
        raise ValueError("invalid_decimal") from exc
    if not dec.is_finite() or abs(dec) > MAX_DEC_AMOUNT:
        raise ValueError("non_finite_or_overflow_decimal")
    try:
        return dec.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    except InvalidOperation as exc:
        raise ValueError("non_finite_or_overflow_decimal") from exc


def generate_synthetic_workload(
    *,
    batch_rows: int = 80,
    stream_events: int = 60,
    base_time: datetime | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Genera cargas determinísticas Batch + Streaming incluyendo duplicados y eventos tardíos válidos."""
    if batch_rows < 0 or stream_events < 0:
        raise ValueError("batch_rows y stream_events deben ser >= 0.")
    now = (base_time or datetime.now(timezone.utc)).astimezone(timezone.utc).replace(microsecond=0)
    regions = ("LATAM", "NA", "EMEA", "APAC")
    currencies = ("USD", "EUR", "ARS", "MXN")
    channels = ("web", "mobile", "pos", "b2b")

    batch: list[dict[str, Any]] = []
    for i in range(batch_rows):
        ts = now - timedelta(minutes=30 + (i % 45))
        qty = (i % 4) + 1
        unit = Decimal("15.50") + Decimal(i % 12) * Decimal("7.25")
        disc = Decimal("2.00") if i % 5 == 0 else Decimal("0.00")
        order_num = i if i != 3 else 2  # duplicado intencional del pedido 2 con versión más reciente
        batch.append(
            {
                "event_id": f"evt-b-{i:05d}",
                "order_id": f"ORD-B-{order_num:05d}",
                "event_timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "region": regions[i % len(regions)],
                "currency": currencies[i % len(currencies)],
                "channel": channels[i % len(channels)],
                "status": "COMPLETED" if i % 11 != 0 else "CANCELLED",
                "quantity": qty,
                "unit_price": str(unit),
                "discount_amount": str(disc),
                "customer_email": f"buyer{i % 25}@enterprise.example",
                "notes": f"batch order {i}",
                "ingestion_source": "batch",
                "partition_id": i % 4,
            }
        )

    stream: list[dict[str, Any]] = []
    for j in range(stream_events):
        offset_min = 12 if j == 5 else (j % 4)
        ts = now - timedelta(minutes=offset_min, seconds=(j * 7) % 60)
        tz_ts = ts.astimezone(timezone(timedelta(hours=-3))).isoformat() if j % 7 == 0 else ts.strftime("%Y-%m-%dT%H:%M:%SZ")
        qty = (j % 3) + 1
        unit = Decimal("24.00") + Decimal(j % 9) * Decimal("5.50")
        stream.append(
            {
                "event_id": f"evt-s-{j:05d}",
                "order_id": f"ORD-S-{j:05d}",
                "event_timestamp": tz_ts,
                "region": regions[(j + 1) % len(regions)],
                "currency": currencies[(j + 1) % len(currencies)],
                "channel": channels[(j + 2) % len(channels)],
                "status": "COMPLETED",
                "quantity": qty,
                "unit_price": str(unit),
                "discount_amount": "0.00",
                "customer_email": f"stream_user{j % 20}@enterprise.example",
                "notes": f"realtime checkout {j}",
                "ingestion_source": "stream",
                "partition_id": j % 6,
            }
        )
    return batch, stream


def ingest_and_clean(
    batch_records: list[dict[str, Any]],
    stream_records: list[dict[str, Any]],
    *,
    late_tolerance_minutes: int = 30,
    max_future_skew_seconds: int = 300,
    reference_now_utc: datetime | None = None,
    persisted_watermark_utc: str | None = None,
    persisted_batch_watermark_utc: str | None = None,
) -> IngestionResult:
    """Valida contratos antes de calcular watermark (con protección anti-reloj-adelantado), anti-PAN, DLQ y latencia por evento."""
    bronze = list(batch_records) + list(stream_records)
    dlq: list[DlqRecord] = []
    event_latencies_ms: list[float] = []
    ref_now = (reference_now_utc or datetime.now(timezone.utc)).astimezone(timezone.utc)
    max_allowed_future_dt = ref_now + timedelta(seconds=max_future_skew_seconds)

    # Pasada 1: Validar TODOS los contratos primero (un evento inválido o de 2099 jamás puede contaminar el watermark)
    validated_stage: list[tuple[datetime, dict[str, Any], str, str, str, str, str, str, int, Decimal, Decimal, Decimal, str, int]] = []

    for rec in bronze:
        ev_t0 = time.perf_counter_ns()
        raw_id_obj = rec.get("event_id")
        raw_id = raw_id_obj.strip() if isinstance(raw_id_obj, str) else ""
        src = str(rec.get("ingestion_source", "batch")).strip().lower()
        if not raw_id:
            dlq.append(DlqRecord("missing", src, "missing_event_id", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue
        if src not in {"batch", "stream"}:
            dlq.append(DlqRecord(raw_id, src, "invalid_ingestion_source", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        order_id = str(rec.get("order_id", "")).strip()
        region = str(rec.get("region", "")).strip().upper()
        currency = str(rec.get("currency", "")).strip().upper()
        channel = str(rec.get("channel", "")).strip().lower()
        status = str(rec.get("status", "")).strip().upper()
        email = str(rec.get("customer_email", "")).strip()
        notes = str(rec.get("notes", ""))

        if not order_id or region not in VALID_REGIONS or currency not in VALID_CURRENCIES:
            dlq.append(DlqRecord(raw_id, src, "invalid_order_region_or_currency", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue
        if channel not in VALID_CHANNELS or status not in VALID_STATUSES:
            dlq.append(DlqRecord(raw_id, src, "invalid_channel_or_status", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue
        if contains_pan_card(notes) or contains_pan_card(email):
            dlq.append(DlqRecord(raw_id, src, "pci_pan_detected_in_payload", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        try:
            dt_utc = _parse_utc(str(rec.get("event_timestamp", "")))
        except ValueError:
            dlq.append(DlqRecord(raw_id, src, "invalid_timestamp", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        if dt_utc > max_allowed_future_dt:
            dlq.append(DlqRecord(raw_id, src, "future_timestamp_beyond_clock_skew", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        try:
            qty = _parse_strict_integer(rec.get("quantity"))
        except ValueError:
            dlq.append(DlqRecord(raw_id, src, "non_integer_quantity", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        disc_raw = rec.get("discount_amount", "0.00")
        if disc_raw is None or str(disc_raw).strip() == "":
            dlq.append(DlqRecord(raw_id, src, "missing_discount_explicit_value", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        try:
            unit_raw_dec = Decimal(str(rec.get("unit_price", "")).strip())
        except InvalidOperation:
            dlq.append(DlqRecord(raw_id, src, "invalid_numeric_fields", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        if not unit_raw_dec.is_finite() or abs(unit_raw_dec) > MAX_DEC_AMOUNT:
            dlq.append(DlqRecord(raw_id, src, "non_finite_or_overflow_decimal", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        try:
            unit_rounded = _parse_bounded_decimal(unit_raw_dec)
            disc = _parse_bounded_decimal(disc_raw)
        except ValueError as exc:
            reason = str(exc) if str(exc) == "non_finite_or_overflow_decimal" else "invalid_numeric_fields"
            dlq.append(DlqRecord(raw_id, src, reason, rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        if qty <= 0 or unit_raw_dec <= 0 or unit_rounded <= Decimal("0.00"):
            dlq.append(DlqRecord(raw_id, src, "non_positive_or_subcent_price", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue
        if disc < Decimal("0.00"):
            dlq.append(DlqRecord(raw_id, src, "negative_discount", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        gross_raw = unit_rounded * Decimal(qty)
        if not gross_raw.is_finite() or gross_raw > MAX_DEC_AMOUNT:
            dlq.append(DlqRecord(raw_id, src, "invalid_or_overflow_net_amount", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue
        gross = gross_raw.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        net = (gross - disc).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if net <= Decimal("0.00") or net > MAX_DEC_AMOUNT:
            dlq.append(DlqRecord(raw_id, src, "invalid_or_overflow_net_amount", rec))
            event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
            continue

        if "partition_id" in rec:
            try:
                part_id = _parse_strict_integer(rec["partition_id"])
            except ValueError:
                dlq.append(DlqRecord(raw_id, src, "invalid_partition_id", rec))
                event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
                continue
            if not (0 <= part_id <= MAX_INT64):
                dlq.append(DlqRecord(raw_id, src, "invalid_partition_id", rec))
                event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)
                continue
        else:
            part_id = 0

        validated_stage.append(
            (dt_utc, rec, raw_id, order_id, region, currency, channel, status, qty, unit_rounded, disc, net, email, part_id)
        )
        event_latencies_ms.append((time.perf_counter_ns() - ev_t0) / 1_000_000.0)

    # Pasada 2: Calcular watermarks independientes por fuente ('batch' vs 'stream') sin inicializar stream con reloj de pared
    valid_stream_dts = [item[0] for item in validated_stage if str(item[1].get("ingestion_source", "batch")).strip().lower() == "stream"]
    valid_batch_dts = [item[0] for item in validated_stage if str(item[1].get("ingestion_source", "batch")).strip().lower() == "batch"]

    persisted_stream_dt: datetime | None = None
    if persisted_watermark_utc:
        try:
            persisted_stream_dt = _parse_utc(persisted_watermark_utc)
        except ValueError:
            persisted_stream_dt = None

    persisted_batch_dt: datetime | None = None
    if persisted_batch_watermark_utc:
        try:
            persisted_batch_dt = _parse_utc(persisted_batch_watermark_utc)
        except ValueError:
            persisted_batch_dt = None

    stream_watermark_dt: datetime | None = persisted_stream_dt
    if valid_stream_dts:
        max_stream_dt = max(valid_stream_dts)
        stream_watermark_dt = max(max_stream_dt, persisted_stream_dt) if persisted_stream_dt is not None else max_stream_dt

    batch_watermark_dt: datetime | None = persisted_batch_dt
    if valid_batch_dts:
        max_batch_dt = max(valid_batch_dts)
        batch_watermark_dt = max(max_batch_dt, persisted_batch_dt) if persisted_batch_dt is not None else max_batch_dt

    stream_late_cutoff_dt = (stream_watermark_dt - timedelta(minutes=5)) if stream_watermark_dt is not None else None
    min_allowed_late_dt = (
        stream_late_cutoff_dt - timedelta(minutes=late_tolerance_minutes)
        if stream_late_cutoff_dt is not None
        else None
    )

    # Pasada 3: Evaluar tolerancia late-event y deduplicación determinística por order_id con precisión de microsegundos y hash canónico
    latest_by_order: dict[str, tuple[datetime, str, str, CleanEvent]] = {}
    duplicates_removed = 0

    for dt_utc, rec, raw_id, order_id, region, currency, channel, status, qty, unit_rounded, disc, net, email, part_id in validated_stage:
        src = str(rec.get("ingestion_source", "batch")).strip().lower()
        if src == "stream" and min_allowed_late_dt is not None and dt_utc < min_allowed_late_dt:
            dlq.append(DlqRecord(raw_id, src, "event_older_than_late_watermark_tolerance", rec))
            continue

        is_late = src == "stream" and stream_late_cutoff_dt is not None and dt_utc < stream_late_cutoff_dt
        clean_base = CleanEvent(
            event_id=raw_id,
            order_id=order_id,
            event_timestamp_utc=dt_utc.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            event_date=dt_utc.strftime("%Y-%m-%d"),
            window_start_utc=_floor_5m_window(dt_utc),
            region=region,
            currency=currency,
            channel=channel,
            status=status,
            quantity=qty,
            unit_price=float(unit_rounded),
            discount_amount=float(disc),
            net_amount=float(net),
            customer_id_hash=hash_pii(email or order_id),
            customer_email_masked=mask_email(email),
            ingestion_source=src,
            partition_id=part_id,
            is_late_event=is_late,
        )
        # Hash canónico estable sobre el contenido de negocio (excluyendo is_late_event y payload_sha256)
        canonical_dict = {
            k: v
            for k, v in dataclasses.asdict(clean_base).items()
            if k not in {"is_late_event", "payload_sha256"}
        }
        payload_sha = hashlib.sha256(
            json.dumps(canonical_dict, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        clean = dataclasses.replace(clean_base, payload_sha256=payload_sha)
        cand_key = (dt_utc, clean.event_id, payload_sha)
        existing = latest_by_order.get(clean.order_id)
        if existing is None:
            latest_by_order[clean.order_id] = (dt_utc, clean.event_id, payload_sha, clean)
        else:
            duplicates_removed += 1
            if cand_key > existing[:3]:
                latest_by_order[clean.order_id] = (dt_utc, clean.event_id, payload_sha, clean)

    silver_events = [
        item[3]
        for item in sorted(latest_by_order.values(), key=lambda tup: (tup[0], tup[1], tup[2]))
    ]
    late_accepted = sum(1 for ev in silver_events if ev.is_late_event)

    stream_wm_str = stream_watermark_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if stream_watermark_dt is not None else None
    batch_wm_str = batch_watermark_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ") if batch_watermark_dt is not None else None

    return IngestionResult(
        bronze_records=bronze,
        silver_events=silver_events,
        dlq_records=dlq,
        duplicates_removed=duplicates_removed,
        late_events_accepted=late_accepted,
        watermark_utc=stream_wm_str,
        event_latencies_ms=event_latencies_ms,
        stream_watermark_utc=stream_wm_str,
        batch_watermark_utc=batch_wm_str,
    )
