"""Controles OWASP para Gobierno de Datos: CWE-1236, CWE-22, CWE-20, CWE-400 y masking PII A02."""

from __future__ import annotations

import hashlib
import re
from datetime import date
from pathlib import Path
from typing import Sequence

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_pii_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except (ImportError, OSError):  # pragma: no cover - fallback portátil a Python puro
    _hash_pii_rs = None
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None


def rust_acceleration_status() -> dict[str, bool]:
    """Informa si el módulo nativo Rust `portfolio_fast_core` está activo."""
    return {"portfolio_fast_core": _hash_pii_rs is not None}

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_IDENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
VALID_CLASSIFICATIONS: frozenset[str] = frozenset({"PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED_PII"})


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


def validate_identifier(value: str, label: str = "identifier") -> str:
    cleaned = value.strip().lower()
    if not SAFE_IDENT_RE.match(cleaned):
        raise ValueError(f"{label} inválido (CWE-20): '{value}'")
    return cleaned


def validate_classification(value: str) -> str:
    cleaned = value.strip().upper()
    if cleaned not in VALID_CLASSIFICATIONS:
        raise ValueError(f"Clasificación de datos inválida (CWE-20): '{value}'")
    return cleaned


def validate_iso_date(date_str: str) -> date:
    if not isinstance(date_str, str) or not ISO_DATE_RE.match(date_str):
        raise ValueError(f"Fecha ISO-8601 inválida (YYYY-MM-DD): '{date_str}'")
    return date.fromisoformat(date_str)


def safe_subpath(root: Path, *parts: str) -> Path:
    """Construye subrutas garantizando contención estricta dentro de root (OWASP A01 / CWE-22)."""
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def check_file_size(file_path: Path, max_mb: int) -> int:
    if not file_path.exists() or not file_path.is_file():
        raise FileNotFoundError(f"Archivo no encontrado: {file_path}")
    size = file_path.stat().st_size
    if size == 0:
        raise ValueError(f"Archivo vacío: {file_path.name}")
    if size > max_mb * 1024 * 1024:
        raise ValueError(f"Archivo '{file_path.name}' excede MAX_INPUT_FILE_MB ({max_mb} MB).")
    return size


def mask_pii_value(value: str) -> str:
    """Enmascara valores PII (correos o teléfonos) neutralizando prefijos de fórmula (OWASP A02 / CWE-1236)."""
    cleaned = value.strip()
    if not cleaned:
        return "***"
    if "@" in cleaned:
        local, _, domain = cleaned.partition("@")
        safe_local = local.lstrip("=+-@\t\r\n")
        prefix = safe_local[:2] if len(safe_local) >= 2 else "*"
        safe_domain = domain.strip()
        return f"{prefix}***@{safe_domain}" if safe_domain else "***"
    if len(cleaned) <= 4:
        return "****"
    return "***" + cleaned[-4:]


def hash_pii_value(value: str) -> str:
    if _hash_pii_rs is not None:
        return _hash_pii_rs(value)
    return hashlib.sha256(value.strip().lower().encode("utf-8")).hexdigest()
