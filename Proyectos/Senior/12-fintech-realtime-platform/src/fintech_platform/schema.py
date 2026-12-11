"""Contrato estricto de transacciones fintech v1.0 (PCI-safe, acelerado con orjson Rust SIMD)."""

from __future__ import annotations

import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

try:
    import orjson as _orjson
except (ImportError, OSError):  # pragma: no cover - fallback portátil a json stdlib
    _orjson = None

from .security import contains_raw_pan, validate_event_size

ACCOUNT_RE = re.compile(r"^ACC-SYN-[0-9]{4,8}$")
TOKEN_RE = re.compile(r"^TOK-[A-Z0-9]{8,32}$")
VALID_MCC = frozenset({"grocery", "retail", "travel", "utilities", "crypto_exchange", "online_gaming", "wire_transfer"})
VALID_COUNTRIES = frozenset({"US", "AR", "BR", "MX", "ES", "GB", "DE", "JP", "SG"})
VALID_CURRENCIES = frozenset({"USD", "EUR", "GBP", "ARS", "BRL", "MXN"})
VALID_CHANNELS = frozenset({"pos", "ecommerce", "mobile_wallet", "atm", "wire"})
VALID_LABELS = frozenset({"normal", "fraud"})
FX_TO_USD: dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "BRL": 0.20,
    "MXN": 0.058,
    "ARS": 0.001,
}

REQUIRED_FIELDS = frozenset(
    {
        "tx_id",
        "account_id",
        "card_token",
        "merchant_id",
        "merchant_category",
        "country",
        "currency",
        "amount",
        "channel",
        "event_ts",
        "schema_version",
    }
)
ALLOWED_FIELDS = REQUIRED_FIELDS | {"notes", "synthetic_label"}
MAX_AMOUNT = 500_000.0


@dataclass(frozen=True)
class TransactionEvent:
    tx_id: str
    account_id: str
    card_token: str
    merchant_id: str
    merchant_category: str
    country: str
    currency: str
    amount_orig: float
    amount_usd: float
    channel: str
    event_ts: datetime
    event_ts_iso: str
    schema_version: str
    notes: str = ""
    synthetic_label: str = "normal"


class TransactionValidationError(ValueError):
    """Error de contrato, PCI o esquema que enruta el mensaje a DLQ."""


def dumps_json_bytes(obj: dict[str, Any]) -> bytes:
    if _orjson is not None:
        return _orjson.dumps(obj)
    return json.dumps(obj).encode("utf-8")


def parse_and_validate_tx(raw_payload: bytes, max_event_bytes: int = 32768) -> TransactionEvent:
    """Valida tamaño, JSON, contrato estricto y ausencia de PAN real (PCI-DSS)."""
    try:
        validate_event_size(raw_payload, max_event_bytes)
    except ValueError as exc:
        raise TransactionValidationError(str(exc)) from exc

    try:
        if _orjson is not None:
            obj = _orjson.loads(raw_payload)
        else:
            obj = json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise TransactionValidationError(f"JSON inválido, profundo o no UTF-8: {type(exc).__name__}") from exc

    if not isinstance(obj, dict):
        raise TransactionValidationError("El payload JSON debe ser un objeto.")

    missing = sorted(REQUIRED_FIELDS - set(obj.keys()))
    if missing:
        raise TransactionValidationError(f"Campos obligatorios faltantes: {missing}")

    extra = sorted(set(obj.keys()) - ALLOWED_FIELDS)
    if extra:
        raise TransactionValidationError(f"Campos no permitidos (additionalProperties=false): {extra}")

    def _req_str(key: str, min_len: int, max_len: int) -> str:
        val = obj.get(key)
        if not isinstance(val, str):
            raise TransactionValidationError(f"Campo '{key}' debe ser string.")
        cleaned = val.strip()
        if not (min_len <= len(cleaned) <= max_len):
            raise TransactionValidationError(f"Longitud inválida en '{key}' ({len(cleaned)}).")
        return cleaned

    tx_id = _req_str("tx_id", 8, 64).upper()
    account_id = _req_str("account_id", 8, 32).upper()
    if not ACCOUNT_RE.match(account_id):
        raise TransactionValidationError(f"account_id no sintético o inválido: '{account_id}'")

    card_token = _req_str("card_token", 12, 40).upper()
    if not TOKEN_RE.match(card_token) or contains_raw_pan(card_token):
        raise TransactionValidationError("card_token inválido o posible PAN real detectado (PCI-DSS).")

    merchant_id = _req_str("merchant_id", 4, 32).upper()
    mcc = _req_str("merchant_category", 3, 32).lower()
    if mcc not in VALID_MCC:
        raise TransactionValidationError(f"merchant_category fuera de dominio: '{mcc}'")

    country = _req_str("country", 2, 2).upper()
    if country not in VALID_COUNTRIES:
        raise TransactionValidationError(f"country fuera de dominio: '{country}'")

    currency = _req_str("currency", 3, 3).upper()
    if currency not in VALID_CURRENCIES:
        raise TransactionValidationError(f"currency fuera de dominio: '{currency}'")

    channel = _req_str("channel", 3, 24).lower()
    if channel not in VALID_CHANNELS:
        raise TransactionValidationError(f"channel fuera de dominio: '{channel}'")

    schema_version = _req_str("schema_version", 1, 16)
    if schema_version != "1.0":
        raise TransactionValidationError(f"schema_version no soportada: '{schema_version}'")

    raw_amount: Any = obj.get("amount")
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (int, float)):
        raise TransactionValidationError("amount debe ser numérico.")
    amount = float(raw_amount)
    if not math.isfinite(amount) or amount <= 0.0 or amount > MAX_AMOUNT:
        raise TransactionValidationError(f"amount fuera de rango: {raw_amount}")

    raw_ts = _req_str("event_ts", 10, 40)
    try:
        parsed_ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        parsed_ts = parsed_ts.replace(tzinfo=timezone.utc) if parsed_ts.tzinfo is None else parsed_ts.astimezone(timezone.utc)
    except ValueError as exc:
        raise TransactionValidationError(f"event_ts ISO-8601 inválido: '{raw_ts}'") from exc

    raw_notes = obj.get("notes", "")
    if not isinstance(raw_notes, str) or len(raw_notes) > 200:
        raise TransactionValidationError("notes debe ser string <= 200 caracteres.")
    if contains_raw_pan(raw_notes):
        raise TransactionValidationError("Posible PAN real detectado en notes (bloqueado PCI-DSS).")

    raw_label = obj.get("synthetic_label", "normal")
    if not isinstance(raw_label, str) or raw_label.lower() not in VALID_LABELS:
        raise TransactionValidationError(f"synthetic_label inválido: '{raw_label}'")

    amount_usd = round(amount * FX_TO_USD[currency], 2)
    return TransactionEvent(
        tx_id=tx_id,
        account_id=account_id,
        card_token=card_token,
        merchant_id=merchant_id,
        merchant_category=mcc,
        country=country,
        currency=currency,
        amount_orig=round(amount, 2),
        amount_usd=amount_usd,
        channel=channel,
        event_ts=parsed_ts,
        event_ts_iso=parsed_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        schema_version=schema_version,
        notes=raw_notes.strip(),
        synthetic_label=raw_label.lower(),
    )
