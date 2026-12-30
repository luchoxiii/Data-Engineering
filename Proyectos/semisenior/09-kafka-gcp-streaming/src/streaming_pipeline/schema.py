"""Contrato de eventos v1.0 y validación estricta de payloads streaming."""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

from .security import loads_json_bytes, validate_event_size

VALID_EVENT_TYPES = frozenset({"order_created", "payment_captured", "order_cancelled", "refund_issued"})
VALID_REGIONS = frozenset({"LATAM_SOUTH", "LATAM_NORTH", "NORTH_AMERICA", "EUROPE"})
CURRENCY_SCALES: dict[str, int] = {
    "USD": 2,
    "EUR": 2,
    "GBP": 2,
    "ARS": 2,
    "BRL": 2,
    "MXN": 2,
    "COP": 2,
    "CLP": 0,
    "JPY": 0,
}
VALID_CURRENCIES = frozenset(CURRENCY_SCALES.keys())
REQUIRED_FIELDS = frozenset(
    {
        "event_id",
        "event_type",
        "order_id",
        "customer_id",
        "store_id",
        "region",
        "currency",
        "amount",
        "event_ts",
        "schema_version",
    }
)
ALLOWED_FIELDS = REQUIRED_FIELDS | {"notes"}
MAX_AMOUNT = Decimal("1000000")
_ZERO_DECIMAL = Decimal("0")


@dataclass(frozen=True)
class ValidatedOrderEvent:
    event_id: str
    event_type: str
    order_id: str
    customer_id: str
    store_id: str
    region: str
    currency: str
    amount: Decimal
    event_ts: datetime
    event_ts_iso: str
    schema_version: str
    notes: str = ""


class EventValidationError(ValueError):
    """Error de validación de contrato/esquema de evento (enruta el mensaje a DLQ)."""


def currency_quantum(currency: str) -> Decimal:
    """Devuelve la unidad mínima (quantum Decimal) para la moneda especificada."""
    scale = CURRENCY_SCALES.get(currency.upper())
    if scale is None:
        raise EventValidationError(f"currency fuera de dominio: '{currency}'")
    return Decimal("1") if scale == 0 else Decimal("1").scaleb(-scale)


def quantize_currency_amount(raw_amount: Any, currency: str) -> Decimal:
    """Parsea y cuantiza un monto monetario con Decimal (ROUND_HALF_UP) y rechaza montos sub-unidad (<= 0)."""
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (int, float, Decimal)):
        raise EventValidationError("amount debe ser numérico.")

    if isinstance(raw_amount, float):
        if not math.isfinite(raw_amount):
            raise EventValidationError(f"amount inválido o no finito: {raw_amount}")
        try:
            raw_dec = Decimal(str(raw_amount))
        except InvalidOperation as exc:
            raise EventValidationError(f"amount inválido: {raw_amount}") from exc
    elif isinstance(raw_amount, Decimal):
        if not raw_amount.is_finite():
            raise EventValidationError(f"amount inválido o no finito: {raw_amount}")
        raw_dec = raw_amount
    else:
        raw_dec = Decimal(raw_amount)

    if raw_dec <= _ZERO_DECIMAL or raw_dec > MAX_AMOUNT:
        raise EventValidationError(f"amount inválido o fuera de rango: {raw_amount}")

    quantum = currency_quantum(currency)
    quantized = raw_dec.quantize(quantum, rounding=ROUND_HALF_UP)
    if quantized <= _ZERO_DECIMAL or quantized > MAX_AMOUNT:
        raise EventValidationError(
            f"amount menor a la unidad mínima de {currency} tras redondeo ({raw_amount} -> {quantized})"
        )
    return quantized


def parse_and_validate_event(raw_payload: bytes, max_event_bytes: int = 65536) -> ValidatedOrderEvent:
    """Valida tamaño, JSON y todas las reglas del contrato RetailOrderStreamEvent v1.0."""
    try:
        validate_event_size(raw_payload, max_event_bytes)
    except ValueError as exc:
        raise EventValidationError(str(exc)) from exc

    try:
        obj = loads_json_bytes(raw_payload)
    except (UnicodeDecodeError, ValueError, RecursionError) as exc:
        raise EventValidationError(f"JSON inválido, profundo o no UTF-8: {type(exc).__name__}") from exc

    if not isinstance(obj, dict):
        raise EventValidationError("El payload JSON debe ser un objeto.")

    missing = sorted(REQUIRED_FIELDS - set(obj.keys()))
    if missing:
        raise EventValidationError(f"Campos obligatorios faltantes: {missing}")

    extra = sorted(set(obj.keys()) - ALLOWED_FIELDS)
    if extra:
        raise EventValidationError(f"Campos no permitidos por el contrato (additionalProperties=false): {extra}")

    def _req_str(key: str, min_len: int, max_len: int) -> str:
        val = obj.get(key)
        if not isinstance(val, str):
            raise EventValidationError(f"Campo '{key}' debe ser string.")
        cleaned = val.strip()
        if not (min_len <= len(cleaned) <= max_len):
            raise EventValidationError(f"Longitud inválida en '{key}' ({len(cleaned)}).")
        return cleaned

    event_id = _req_str("event_id", 8, 64)
    event_type = _req_str("event_type", 4, 32).lower()
    if event_type not in VALID_EVENT_TYPES:
        raise EventValidationError(f"event_type fuera de dominio: '{event_type}'")

    order_id = _req_str("order_id", 4, 64).upper()
    customer_id = _req_str("customer_id", 4, 64).upper()
    store_id = _req_str("store_id", 3, 32).upper()

    region = _req_str("region", 2, 32).upper()
    if region not in VALID_REGIONS:
        raise EventValidationError(f"region fuera de dominio: '{region}'")

    currency = _req_str("currency", 3, 3).upper()
    if currency not in VALID_CURRENCIES:
        raise EventValidationError(f"currency fuera de dominio: '{currency}'")

    schema_version = _req_str("schema_version", 1, 16)
    if schema_version != "1.0":
        raise EventValidationError(f"schema_version no soportada: '{schema_version}'")

    amount = quantize_currency_amount(obj.get("amount"), currency)

    raw_ts = _req_str("event_ts", 10, 40)
    try:
        parsed_ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
        if parsed_ts.tzinfo is None:
            parsed_ts = parsed_ts.replace(tzinfo=timezone.utc)
        else:
            parsed_ts = parsed_ts.astimezone(timezone.utc)
    except ValueError as exc:
        raise EventValidationError(f"event_ts ISO-8601 inválido: '{raw_ts}'") from exc

    raw_notes = obj.get("notes", "")
    if not isinstance(raw_notes, str) or len(raw_notes) > 200:
        raise EventValidationError("notes debe ser string <= 200 caracteres.")

    return ValidatedOrderEvent(
        event_id=event_id,
        event_type=event_type,
        order_id=order_id,
        customer_id=customer_id,
        store_id=store_id,
        region=region,
        currency=currency,
        amount=amount,
        event_ts=parsed_ts,
        event_ts_iso=parsed_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        schema_version=schema_version,
        notes=raw_notes.strip(),
    )
