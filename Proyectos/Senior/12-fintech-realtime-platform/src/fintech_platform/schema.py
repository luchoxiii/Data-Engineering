"""Contrato estricto de transacciones fintech v1.0 (PCI-safe, Decimal exacto por moneda, acelerado con orjson)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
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
VALID_LABELS = frozenset({"normal", "fraud", "unknown"})

CURRENCY_DECIMALS: dict[str, int] = {
    "USD": 2,
    "EUR": 2,
    "GBP": 2,
    "BRL": 2,
    "MXN": 2,
    "ARS": 2,
}
FX_TO_USD: dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "BRL": 0.20,
    "MXN": 0.058,
    "ARS": 0.001,
}
FX_TO_USD_DEC: dict[str, Decimal] = {k: Decimal(str(v)) for k, v in FX_TO_USD.items()}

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
MAX_AMOUNT_DEC = Decimal("500000.00")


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
    synthetic_label: str = "unknown"


class TransactionValidationError(ValueError):
    """Error de contrato, PCI o esquema que enruta el mensaje a DLQ."""


def dumps_json_bytes(obj: dict[str, Any]) -> bytes:
    if _orjson is not None:
        return _orjson.dumps(obj)
    return json.dumps(obj).encode("utf-8")


def _parse_amount_decimal(raw_amount: Any, currency: str) -> tuple[Decimal, Decimal]:
    """Valida amount con precisión decimal por moneda antes de convertir a USD (evita OverflowError y subcentavos)."""
    if isinstance(raw_amount, bool) or not isinstance(raw_amount, (int, float, Decimal)):
        raise TransactionValidationError("amount debe ser numérico.")
    try:
        dec = raw_amount if isinstance(raw_amount, Decimal) else Decimal(str(raw_amount))
    except (InvalidOperation, ValueError, OverflowError) as exc:
        raise TransactionValidationError(f"amount numérico inválido o desbordado: {type(exc).__name__}") from exc

    if not dec.is_finite() or dec <= Decimal("0") or dec > MAX_AMOUNT_DEC:
        raise TransactionValidationError(f"amount fuera de rango: {raw_amount}")

    decimals = CURRENCY_DECIMALS.get(currency, 2)
    quantum = Decimal("1").scaleb(-decimals)
    min_unit = quantum
    if dec < min_unit:
        raise TransactionValidationError(
            f"amount sub-unidad para '{currency}' ({dec} < {min_unit}): rechazado antes de redondear a cero."
        )
    try:
        amount_orig_dec = dec.quantize(quantum, rounding=ROUND_HALF_UP)
        usd_quantum = Decimal("0.01")
        amount_usd_dec = (amount_orig_dec * FX_TO_USD_DEC[currency]).quantize(usd_quantum, rounding=ROUND_HALF_UP)
    except (InvalidOperation, OverflowError) as exc:
        raise TransactionValidationError(f"Error de cuantización decimal en amount: {type(exc).__name__}") from exc

    if amount_orig_dec <= Decimal("0") or amount_usd_dec <= Decimal("0"):
        raise TransactionValidationError(
            f"amount redondea a cero tras conversión FX ({currency} -> USD): {raw_amount}"
        )
    return amount_orig_dec, amount_usd_dec


def parse_and_validate_tx(raw_payload: bytes, max_event_bytes: int = 32768) -> TransactionEvent:
    """Valida tamaño, JSON (normalizando errores orjson/stdlib), contrato estricto, decimales y PCI-DSS."""
    try:
        validate_event_size(raw_payload, max_event_bytes)
    except ValueError as exc:
        raise TransactionValidationError(str(exc)) from exc

    try:
        if _orjson is not None:
            obj = _orjson.loads(raw_payload)
        else:
            obj = json.loads(raw_payload.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, RecursionError, OverflowError) as exc:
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

    amount_orig_dec, amount_usd_dec = _parse_amount_decimal(obj.get("amount"), currency)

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

    if "synthetic_label" not in obj or obj.get("synthetic_label") is None:
        label_norm = "unknown"
    else:
        raw_label = obj.get("synthetic_label")
        if not isinstance(raw_label, str) or raw_label.strip().lower() not in VALID_LABELS:
            raise TransactionValidationError(f"synthetic_label inválido: '{raw_label}'")
        label_norm = raw_label.strip().lower()

    return TransactionEvent(
        tx_id=tx_id,
        account_id=account_id,
        card_token=card_token,
        merchant_id=merchant_id,
        merchant_category=mcc,
        country=country,
        currency=currency,
        amount_orig=float(amount_orig_dec),
        amount_usd=float(amount_usd_dec),
        channel=channel,
        event_ts=parsed_ts,
        event_ts_iso=parsed_ts.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        schema_version=schema_version,
        notes=raw_notes.strip(),
        synthetic_label=label_norm,
    )
