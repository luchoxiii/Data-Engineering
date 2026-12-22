"""Controles OWASP para streaming + aceleración Rust portátil (orjson + portfolio_fast_core)."""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any, Sequence

try:
    import orjson as _orjson
except (ImportError, OSError):  # pragma: no cover - fallback portátil a json stdlib
    _orjson = None

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except (ImportError, OSError):  # pragma: no cover - fallback portátil a Python puro
    _hash_pii_email_rs = None
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
EMAIL_PII_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
BEARER_OR_KEY_RE = re.compile(r"(?i)(Bearer\s+[A-Za-z0-9._-]{12,}|AIza[0-9A-Za-z_-]{20,}|AKIA[0-9A-Z]{16})")


def rust_acceleration_status() -> dict[str, bool]:
    """Informa qué módulos nativos Rust están activos en el runtime actual."""
    return {
        "orjson": _orjson is not None,
        "portfolio_fast_core": _sanitize_csv_value_rs is not None,
    }


def dumps_json_bytes(payload: Any) -> bytes:
    """Serializa JSON UTF-8 usando orjson (Rust SIMD) con fallback seguro a json stdlib."""
    if _orjson is not None:
        try:
            return _orjson.dumps(payload)
        except TypeError:
            pass
    return json.dumps(payload, default=str).encode("utf-8")


def loads_json_bytes(raw_payload: bytes) -> Any:
    """Deserializa JSON UTF-8 usando orjson (Rust SIMD) con fallback a json stdlib."""
    if _orjson is not None:
        return _orjson.loads(raw_payload)
    return json.loads(raw_payload.decode("utf-8"))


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
    """Sanitiza un lote completo de strings contra CWE-1236 usando Rust paralelo si está disponible."""
    if not values:
        return []
    if _sanitize_csv_batch_rs is not None:
        return _sanitize_csv_batch_rs(values)
    return [str(sanitize_csv_value(v)) for v in values]


def validate_run_id(run_id: str) -> str:
    """Valida run_id mediante allowlist estricta (OWASP A01 / CWE-22)."""
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    return run_id


def safe_subpath(root: Path, *parts: str) -> Path:
    """Construye subruta garantizando contención estricta dentro de root (CWE-22)."""
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part):
            raise ValueError(f"Segmento de ruta inseguro: '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def validate_event_size(raw_payload: bytes, max_event_bytes: int) -> None:
    """Rechaza mensajes sobredimensionados para prevenir DoS en consumidores (OWASP A04 / CWE-400)."""
    if len(raw_payload) == 0:
        raise ValueError("Payload vacío.")
    if len(raw_payload) > max_event_bytes:
        raise ValueError(
            f"Evento excede el límite MAX_EVENT_BYTES ({len(raw_payload)} > {max_event_bytes} bytes)."
        )


def hash_pii(raw_value: str) -> str:
    """Seudonimiza identificadores sensibles con SHA-256 (acelerado vía Rust si está instalado)."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(raw_value)
    return hashlib.sha256(raw_value.strip().lower().encode("utf-8")).hexdigest()


def redact_pii_payload(raw_text: str) -> str:
    """Redacta correos PII y posibles tokens antes de persistir payloads crudos en DLQ."""
    masked = EMAIL_PII_RE.sub("[REDACTED_EMAIL]", raw_text)
    return BEARER_OR_KEY_RE.sub("[REDACTED_TOKEN]", masked)
