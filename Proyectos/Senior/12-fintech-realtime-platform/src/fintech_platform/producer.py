"""Generador sintético de transacciones fintech con inyección controlada de fraude, duplicados y retrasos."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from .broker import EventBroker
from .logger import get_logger
from .schema import dumps_json_bytes

logger = get_logger(__name__)

NORMAL_MCCS = ("grocery", "retail", "travel", "utilities")
HIGH_RISK_MCCS = ("crypto_exchange", "online_gaming", "wire_transfer")
COUNTRIES = ("US", "ES", "BR", "MX", "GB", "DE")
CURRENCIES = ("USD", "EUR", "GBP")
CHANNELS = ("pos", "ecommerce", "mobile_wallet")


@dataclass(frozen=True)
class GeneratorStats:
    total_published: int
    unique_valid_generated: int
    fraud_patterns_injected: int
    duplicates_injected: int
    invalid_injected: int
    late_within_window_injected: int
    too_late_injected: int


def generate_fintech_stream(
    broker: EventBroker,
    topic: str,
    total_events: int = 2000,
    seed: int = 42,
    fraud_rate: float = 0.06,
    duplicate_rate: float = 0.04,
    invalid_rate: float = 0.03,
    late_rate: float = 0.03,
) -> GeneratorStats:
    """Publica un flujo sintético PCI-safe particionado por account_id."""
    rng = random.Random(seed)
    cur_ts = datetime(2025, 3, 10, 14, 0, 0, tzinfo=timezone.utc)
    num_accounts = 250
    home_country = {i: COUNTRIES[i % len(COUNTRIES)] for i in range(1, num_accounts + 1)}

    valid_history: list[tuple[str, bytes]] = []
    published = 0
    frauds = 0
    dups = 0
    invalids = 0
    late_ok = 0
    too_late = 0
    seq = 0

    while published < total_events:
        seq += 1
        cur_ts = cur_ts + timedelta(milliseconds=350)
        acc_num = (seq % num_accounts) + 1
        acc_id = f"ACC-SYN-{acc_num:05d}"
        tok = f"TOK-SYN{acc_num:05d}ABCD"
        roll = rng.random()

        # 1. Mensajes inválidos (JSON corrupto, monto negativo, CWE-1236, posible PAN PCI) -> DLQ
        if roll < invalid_rate:
            invalids += 1
            mode = invalids % 4
            if mode == 0:
                payload = b"{broken_fintech_json"
            elif mode == 1:
                payload = dumps_json_bytes(
                    {
                        "tx_id": f"TX-BAD-{seq:07d}",
                        "account_id": acc_id,
                        "card_token": tok,
                        "merchant_id": "MRC-0001",
                        "merchant_category": "retail",
                        "country": "US",
                        "currency": "USD",
                        "amount": -150.0,
                        "channel": "ecommerce",
                        "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "schema_version": "1.0",
                        "notes": "=CMD|' /C calc'!A0",
                    }
                )
            elif mode == 2:
                # Simula intento de envío de PAN real (Luhn-válido, bloqueado por control PCI-DSS)
                pan_sim = "-".join(["4111", "1111", "1111", "1111"])
                payload = dumps_json_bytes(
                    {
                        "tx_id": f"TX-PCI-{seq:07d}",
                        "account_id": acc_id,
                        "card_token": tok,
                        "merchant_id": "MRC-0002",
                        "merchant_category": "retail",
                        "country": "US",
                        "currency": "USD",
                        "amount": 50.0,
                        "channel": "pos",
                        "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "schema_version": "1.0",
                        "notes": f"raw_pan_{pan_sim}",
                    }
                )
            else:
                payload = dumps_json_bytes(
                    {
                        "tx_id": f"TX-EXTRA-{seq:07d}",
                        "account_id": acc_id,
                        "unexpected_field": True,
                    }
                )
            broker.publish(topic, acc_id, payload)
            published += 1
            continue

        # 2. Duplicados at-least-once
        if valid_history and roll < (invalid_rate + duplicate_rate):
            dup_acc, dup_payload = rng.choice(valid_history[-min(60, len(valid_history)) :])
            broker.publish(topic, dup_acc, dup_payload)
            published += 1
            dups += 1
            continue

        # 3. Patrones de fraude etiquetados (4 escenarios reales de reglas)
        if roll < (invalid_rate + duplicate_rate + fraud_rate) and published + 4 <= total_events:
            pattern = frauds % 4
            if pattern == 0:
                # HIGH_AMOUNT_ANOMALY (> $5,000 USD)
                ev = {
                    "tx_id": f"TX-FRD-AMT-{seq:07d}",
                    "account_id": acc_id,
                    "card_token": tok,
                    "merchant_id": "MRC-LUX-901",
                    "merchant_category": "retail",
                    "country": home_country[acc_num],
                    "currency": "USD",
                    "amount": round(rng.uniform(5800.0, 18500.0), 2),
                    "channel": "ecommerce",
                    "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                    "schema_version": "1.0",
                    "notes": "high_amount_spike",
                    "synthetic_label": "fraud",
                }
                raw = dumps_json_bytes(ev)
                broker.publish(topic, acc_id, raw)
                valid_history.append((acc_id, raw))
                published += 1
                frauds += 1
                continue

            if pattern == 1:
                # CARD_VELOCITY_BURST (4 txs en 6 segundos sobre una cuenta dedicada)
                vel_acc_num = 1000 + frauds
                vel_acc = f"ACC-SYN-{vel_acc_num:05d}"
                vel_tok = f"TOK-SYN{vel_acc_num:05d}ABCD"
                for burst_i in range(4):
                    cur_ts = cur_ts + timedelta(seconds=2)
                    ev = {
                        "tx_id": f"TX-FRD-VEL-{seq:07d}-{burst_i}",
                        "account_id": vel_acc,
                        "card_token": vel_tok,
                        "merchant_id": f"MRC-VEL-{burst_i:03d}",
                        "merchant_category": "retail",
                        "country": "US",
                        "currency": "USD",
                        "amount": round(rng.uniform(15.0, 85.0), 2),
                        "channel": "ecommerce",
                        "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "schema_version": "1.0",
                        "notes": "velocity_probe",
                        "synthetic_label": "fraud" if burst_i == 3 else "normal",
                    }
                    raw = dumps_json_bytes(ev)
                    broker.publish(topic, vel_acc, raw)
                    valid_history.append((vel_acc, raw))
                    published += 1
                frauds += 1
                continue

            if pattern == 2:
                # IMPOSSIBLE_TRAVEL (2 países distintos en 10s sobre una cuenta dedicada)
                trv_acc_num = 2000 + frauds
                trv_acc = f"ACC-SYN-{trv_acc_num:05d}"
                trv_tok = f"TOK-SYN{trv_acc_num:05d}ABCD"
                for hop_i, ctry in enumerate(("US", "JP")):
                    cur_ts = cur_ts + timedelta(seconds=5)
                    ev = {
                        "tx_id": f"TX-FRD-TRV-{seq:07d}-{hop_i}",
                        "account_id": trv_acc,
                        "card_token": trv_tok,
                        "merchant_id": f"MRC-TRV-{hop_i:03d}",
                        "merchant_category": "travel",
                        "country": ctry,
                        "currency": "USD",
                        "amount": round(rng.uniform(90.0, 420.0), 2),
                        "channel": "pos",
                        "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                        "schema_version": "1.0",
                        "notes": "cross_border_hop",
                        "synthetic_label": "fraud" if hop_i == 1 else "normal",
                    }
                    raw = dumps_json_bytes(ev)
                    broker.publish(topic, trv_acc, raw)
                    valid_history.append((trv_acc, raw))
                    published += 1
                frauds += 1
                continue

            # HIGH_RISK_MCC_SPIKE (crypto/wire/gaming >= $1,500 USD)
            ev = {
                "tx_id": f"TX-FRD-MCC-{seq:07d}",
                "account_id": acc_id,
                "card_token": tok,
                "merchant_id": "MRC-CRY-777",
                "merchant_category": HIGH_RISK_MCCS[seq % len(HIGH_RISK_MCCS)],
                "country": home_country[acc_num],
                "currency": "USD",
                "amount": round(rng.uniform(1800.0, 4200.0), 2),
                "channel": "wire",
                "event_ts": cur_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "schema_version": "1.0",
                "notes": "high_risk_mcc_tx",
                "synthetic_label": "fraud",
            }
            raw = dumps_json_bytes(ev)
            broker.publish(topic, acc_id, raw)
            valid_history.append((acc_id, raw))
            published += 1
            frauds += 1
            continue

        # 4. Eventos tardíos / fuera de orden (mitad aceptables <=30s, mitad fuera de watermark >90s)
        ev_ts = cur_ts
        if seq > 250 and roll < (invalid_rate + duplicate_rate + fraud_rate + late_rate):
            if (late_ok + too_late) % 2 == 0:
                ev_ts = cur_ts - timedelta(seconds=15)
                late_ok += 1
            else:
                ev_ts = cur_ts - timedelta(seconds=120)
                too_late += 1

        ev = {
            "tx_id": f"TX-NRM-{seq:07d}",
            "account_id": acc_id,
            "card_token": tok,
            "merchant_id": f"MRC-{(seq % 40) + 1:04d}",
            "merchant_category": NORMAL_MCCS[seq % len(NORMAL_MCCS)],
            "country": home_country[acc_num],
            "currency": CURRENCIES[seq % len(CURRENCIES)],
            "amount": round(rng.uniform(10.0, 280.0), 2),
            "channel": CHANNELS[seq % len(CHANNELS)],
            "event_ts": ev_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "schema_version": "1.0",
            "notes": "tx_ok",
            "synthetic_label": "normal",
        }
        raw = dumps_json_bytes(ev)
        broker.publish(topic, acc_id, raw)
        valid_history.append((acc_id, raw))
        published += 1

    logger.info(
        "Productor fintech OK | publicados=%d | únicos=%d | fraudes=%d | dup=%d | inválidos=%d | late=%d/%d",
        published,
        len(valid_history),
        frauds,
        dups,
        invalids,
        late_ok,
        too_late,
    )
    return GeneratorStats(
        total_published=published,
        unique_valid_generated=len(valid_history),
        fraud_patterns_injected=frauds,
        duplicates_injected=dups,
        invalid_injected=invalids,
        late_within_window_injected=late_ok,
        too_late_injected=too_late,
    )
