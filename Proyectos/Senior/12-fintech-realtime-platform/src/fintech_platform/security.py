"""Controles OWASP y PCI-DSS para fintech: CWE-1236, CWE-22, CWE-400, anti-PAN y SHA-256."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Sequence

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_sha256_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except (ImportError, OSError):  # pragma: no cover - fallback portátil a Python puro
    _hash_sha256_rs = None
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None


def rust_acceleration_status() -> dict[str, bool]:
    """Informa qué aceleradores nativos Rust están activos en el runtime actual."""
    try:
        import orjson  # noqa: F401
        has_orjson = True
    except (ImportError, OSError):
        has_orjson = False
    return {
        "orjson": has_orjson,
        "portfolio_fast_core": _hash_sha256_rs is not None,
    }

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
RAW_PAN_CANDIDATE_RE = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
    if not isinstance(value, str) or not value:
        return value
    if _sanitize_csv_value_rs is not None:
        return _sanitize_csv_value_rs(value)
    stripped = value.lstrip()
    if (value and value[0] in FORMULA_PREFIXES) or (stripped and stripped[0] in FORMULA_PREFIXES):
        if value == stripped and SAFE_NEGATIVE_NUM_RE.match(stripped):
            return value
        return "'" + value
    return value


def sanitize_csv_values_batch(values: Sequence[str]) -> list[str]:
    if not values:
        return []
    if _sanitize_csv_batch_rs is not None:
        return _sanitize_csv_batch_rs(values)
    return [str(sanitize_csv_value(v)) for v in values]


def _luhn_valid(digits: str) -> bool:
    total = 0
    parity = len(digits) % 2
    for idx, ch in enumerate(digits):
        d = int(ch)
        if idx % 2 == parity:
            d *= 2
            if d > 9:
                d -= 9
        total += d
    return (total % 10) == 0


def contains_raw_pan(text: str) -> bool:
    """Detecta posibles números de tarjeta reales (PAN 13-19 dígitos Luhn) para cumplimiento PCI-DSS."""
    for match in RAW_PAN_CANDIDATE_RE.finditer(text):
        digits = re.sub(r"[^0-9]", "", match.group(0))
        if 13 <= len(digits) <= 19 and _luhn_valid(digits):
            return True
    return False


def redact_sensitive_for_dlq(raw_text: str) -> str:
    """Redacta PANs, tokens de tarjeta y cuentas sintéticas (`ACC-***0012`) antes de exportar a DLQ."""
    redacted = RAW_PAN_CANDIDATE_RE.sub("[REDACTED_PAN]", raw_text)
    redacted = re.sub(r"TOK-[A-Z0-9]{4,32}", "TOK-***REDACTED***", redacted)
    redacted = re.sub(r"ACC-SYN-[0-9]{4,8}", lambda m: f"ACC-***{m.group(0)[-4:]}", redacted)
    return redacted[:400]


def hash_token_sha256(token: str) -> str:
    """Pseudonimiza card_token con SHA-256 determinístico (acelerado con Rust si está instalado)."""
    if _hash_sha256_rs is not None:
        return _hash_sha256_rs(token)
    return hashlib.sha256(token.strip().lower().encode("utf-8")).hexdigest()


def validate_event_size(raw_payload: bytes, max_event_bytes: int) -> None:
    """Bloquea payloads vacíos o sobredimensionados (OWASP A04 / CWE-400)."""
    if len(raw_payload) == 0:
        raise ValueError("Payload de transacción vacío.")
    if len(raw_payload) > max_event_bytes:
        raise ValueError(
            f"Evento excede MAX_EVENT_BYTES ({len(raw_payload)} > {max_event_bytes} bytes)."
        )


def validate_run_id(run_id: str) -> str:
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido (CWE-22): '{run_id}'")
    return run_id


def safe_subpath(root: Path, *parts: str) -> Path:
    """Construye subrutas garantizando contención estricta dentro de root (CWE-22)."""
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate
