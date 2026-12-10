"""Utilidades de seguridad OWASP: anti-Path Traversal, anti-Formula Injection, PII SHA-256 y anti-DoS."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
        surrogate_key_rs as _surrogate_key_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _hash_pii_email_rs = None
    _sanitize_csv_value_rs = None
    _surrogate_key_rs = None

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
SAFE_HIVE_SEGMENT_RE = re.compile(r"^[a-z0-9_]{1,32}=[a-z0-9_-]{1,64}$")


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (CWE-1236) ante cualquier espacio/salto Unicode."""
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
    """Valida run_id antes de construir nombres de archivo en cuarentena (CWE-22)."""
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido (posible Path Traversal): '{run_id}'")
    return run_id


def safe_subpath(root: Path, *parts: str, allow_hive: bool = False) -> Path:
    """Construye una subruta garantizando contención dentro de root (OWASP A01 / CWE-22)."""
    base = root.resolve()
    for part in parts:
        is_ok = SAFE_SEGMENT_RE.match(part) or (allow_hive and SAFE_HIVE_SEGMENT_RE.match(part))
        if not is_ok:
            raise ValueError(f"Segmento de ruta inseguro: '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def hash_pii_email(email: str) -> str:
    """Pseudonimiza correos electrónicos con SHA-256 determinístico (OWASP A02)."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(email)
    normalized = email.strip().lower()
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest()


def surrogate_key(*parts: object) -> str:
    """Replica exactamente dbt/macros/surrogate_key.sql: TO_HEX(SHA256(CONCAT(part1, '|', ...)))."""
    if _surrogate_key_rs is not None:
        return _surrogate_key_rs(parts)
    payload = "|".join("_null_" if p is None else str(p) for p in parts)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def mask_email_for_quarantine(email: object) -> str:
    """Enmascara correos antes de exportarlos a cuarentena para evitar fugas de PII."""
    if not isinstance(email, str) or "@" not in email:
        return "***"
    local_part, _, domain = email.strip().partition("@")
    prefix = local_part[:2] if len(local_part) >= 2 else "*"
    return f"{prefix}***@{domain}"


def check_file_size(file_path: Path, max_mb: int) -> None:
    """Evita agotamiento de memoria por archivos de entrada sobredimensionados (OWASP A04 / CWE-400)."""
    if not file_path.exists() or not file_path.is_file():
        raise FileNotFoundError(f"Archivo de entrada no encontrado: {file_path}")
    size_bytes = file_path.stat().st_size
    max_bytes = max_mb * 1024 * 1024
    if size_bytes > max_bytes:
        raise ValueError(
            f"Archivo '{file_path.name}' excede el límite MAX_INPUT_FILE_MB ({max_mb} MB)."
        )
