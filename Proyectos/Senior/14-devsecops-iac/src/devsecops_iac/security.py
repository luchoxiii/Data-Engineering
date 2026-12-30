"""Controles OWASP/DevSecOps (CWE-22, CWE-1236, detección de secretos, SHA-256 y aceleración Rust opcional)."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Sequence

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
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{3,64}$")

HARDCODED_SECRET_RE = re.compile(
    r"(?:AKIA[0-9A-Z]{16}|-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|"
    r"(?:ghp|gho|glpat|xoxb|xoxp|sk|pk)_[A-Za-z0-9]{16,}|"
    r"AIza[0-9A-Za-z_-]{35}|"
    r"(?i:aws_secret_access_key|password|api_key|client_secret)\s*[:=]\s*['\"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{8,}['\"])"
)


def rust_acceleration_status() -> dict[str, bool]:
    return {"portfolio_fast_core": _sanitize_csv_batch_rs is not None}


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


def hash_identity(value: str) -> str:
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(value)
    return hashlib.sha256(value.strip().lower().encode("utf-8")).hexdigest()


def safe_subpath(root: Path, *parts: str) -> Path:
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def validate_run_id(run_id: str) -> str:
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido (CWE-22): '{run_id}'")
    return run_id


def sha256_text(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def scan_for_secrets(text: str) -> list[str]:
    hits: list[str] = []
    for idx, line in enumerate(text.splitlines(), start=1):
        if HARDCODED_SECRET_RE.search(line) and "getenv" not in line and "${{" not in line:
            hits.append(f"line {idx}")
    return hits
