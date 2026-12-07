"""Productor de eventos en tiempo real con inyección controlada de duplicados, errores y retrasos."""

from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

try:
    import orjson as _orjson
except ImportError:  # pragma: no cover - fallback a json stdlib
    _orjson = None

from .broker import StreamBroker
from .logger import get_logger

logger = get_logger(__name__)


def _dumps_json_bytes(payload: dict[str, Any]) -> bytes:
    """Serializa eventos a JSON UTF-8 usando orjson (Rust SIMD) si está instalado."""
    if _orjson is not None:
        return _orjson.dumps(payload)
    return json.dumps(payload).encode("utf-8")

STORES = ("STR-001", "STR-002", "STR-003", "STR-004", "STR-005", "STR-006", "STR-007", "STR-008")
REGIONS = ("LATAM_SOUTH", "LATAM_NORTH", "NORTH_AMERICA", "EUROPE")
CURRENCIES = ("USD", "EUR", "ARS", "BRL", "MXN")
EVENT_TYPES = ("order_created", "payment_captured", "order_cancelled", "refund_issued")


@dataclass(frozen=True)
class ProducerStats:
    total_published: int
    valid_unique_generated: int
    duplicates_injected: int
    invalid_injected: int
    late_within_window_injected: int
    too_late_injected: int


def produce_order_events(
    broker: StreamBroker,
    topic: str,
    total_events: int = 1500,
    seed: int = 42,
    duplicate_rate: float = 0.04,
    invalid_rate: float = 0.03,
    late_rate: float = 0.04,
) -> ProducerStats:
    """Publica un flujo reproducible de eventos JSON particionados por store_id."""
    rng = random.Random(seed)
    base_ts = datetime(2025, 3, 1, 12, 0, 0, tzinfo=timezone.utc)

    valid_payloads: list[tuple[str, bytes]] = []
    published = 0
    dups = 0
    invalids = 0
    late_ok = 0
    too_late = 0

    for idx in range(1, total_events + 1):
        # Avanza el reloj de event-time gradualmente (simula 5 minutos de tráfico)
        cur_ts = base_ts + timedelta(milliseconds=idx * 200)
        store_id = STORES[idx % len(STORES)]
        region = REGIONS[idx % len(REGIONS)]
        roll = rng.random()

        # 1. Inyección de mensajes inválidos (esquema roto, JSON corrupto, fórmula CWE-1236, monto negativo)
        if roll < invalid_rate:
            invalids += 1
            mode = invalids % 4
            if mode == 0:
                payload = b"{corrupt_json_payload"
            elif mode == 1:
                payload = _dumps_json_bytes(
                    {
                        "event_id": f"EVT-BAD-{idx:06d}",
                        "event_type": "order_created",
                        "order_id": f"ORD-{idx:06d}",
                        "customer_id": "CUST-0001",
                        "store_id": store_id,
                        "region": region,
                        "currency": "USD",
                        "amount": -45.0,
                        "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "schema_version": "1.0",
                        "notes": "=CMD|' /C calc'!A0",
                    }
                )
            elif mode == 2:
                payload = _dumps_json_bytes(
                    {
                        "event_id": f"EVT-BAD-{idx:06d}",
                        "event_type": "unknown_type",
                        "order_id": f"ORD-{idx:06d}",
                    }
                )
            else:
                payload = _dumps_json_bytes(
                    {
                        "event_id": f"EVT-BAD-{idx:06d}",
                        "event_type": "order_created",
                        "order_id": f"ORD-{idx:06d}",
                        "customer_id": "CUST-0002",
                        "store_id": store_id,
                        "region": region,
                        "currency": "USD",
                        "amount": 100.0,
                        "event_ts": "2025-02-29T10:00:00Z",
                        "schema_version": "1.0",
                        "notes": "\n+SUM(1,2)",
                    }
                )
            broker.publish(topic, store_id, payload)
            published += 1
            continue

        # 2. Inyección de duplicados (simula entrega at-least-once de Kafka / Pub/Sub)
        if valid_payloads and roll < (invalid_rate + duplicate_rate):
            dup_key, dup_payload = rng.choice(valid_payloads[-min(50, len(valid_payloads)) :])
            broker.publish(topic, dup_key, dup_payload)
            published += 1
            dups += 1
            continue

        # 3. Inyección de eventos tardíos (mitad dentro de allowed_lateness=120s, mitad fuera >180s)
        ev_ts = cur_ts
        if idx > 300 and roll < (invalid_rate + duplicate_rate + late_rate):
            if (late_ok + too_late) % 2 == 0:
                ev_ts = cur_ts - timedelta(seconds=65)  # Tardío aceptable (< 120s)
                late_ok += 1
            else:
                ev_ts = cur_ts - timedelta(seconds=240)  # Demasiado tardío (> 120s watermark)
                too_late += 1

        event_dict = {
            "event_id": f"EVT-2025-{idx:07d}",
            "event_type": EVENT_TYPES[idx % len(EVENT_TYPES)],
            "order_id": f"ORD-2025-{idx:07d}",
            "customer_id": f"CUST-{(idx % 250) + 1:05d}",
            "store_id": store_id,
            "region": region,
            "currency": CURRENCIES[idx % len(CURRENCIES)],
            "amount": round(rng.uniform(12.0, 2200.0), 2),
            "event_ts": ev_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "schema_version": "1.0",
            "notes": "stream_ok",
        }
        encoded = _dumps_json_bytes(event_dict)
        broker.publish(topic, store_id, encoded)
        valid_payloads.append((store_id, encoded))
        published += 1

    logger.info(
        "Productor finalizó | publicados=%d | únicos=%d | duplicados=%d | inválidos=%d | tardíos=%d/%d",
        published,
        len(valid_payloads),
        dups,
        invalids,
        late_ok,
        too_late,
    )
    return ProducerStats(
        total_published=published,
        valid_unique_generated=len(valid_payloads),
        duplicates_injected=dups,
        invalid_injected=invalids,
        late_within_window_injected=late_ok,
        too_late_injected=too_late,
    )
