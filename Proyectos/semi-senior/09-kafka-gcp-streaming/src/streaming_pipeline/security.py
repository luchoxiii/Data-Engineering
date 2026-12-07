"""Controles OWASP para streaming: anti-CWE-1236, anti-CWE-22, anti-DoS (CWE-400) y PII SHA-256."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _hash_pii_email_rs = None
    _sanitize_csv_value_rs = None

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")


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
