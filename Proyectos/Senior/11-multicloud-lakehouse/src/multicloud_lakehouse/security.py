"""Controles OWASP para Lakehouse Multi-Cloud: CWE-1236, CWE-22, CWE-400, A02 PII y validación."""

from __future__ import annotations

import hashlib
import re
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Sequence

try:
    from portfolio_fast_core import (
        hash_pii_batch as _hash_pii_batch_rs,
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except (ImportError, OSError):  # pragma: no cover - fallback portátil a Python puro
    _hash_pii_batch_rs = None
    _hash_pii_email_rs = None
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
        "portfolio_fast_core": _hash_pii_batch_rs is not None,
        "orjson": has_orjson,
    }

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.=-]{1,128}$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}\.[A-Za-z]{2,24}$")
NULL_SENTINELS: frozenset[str] = frozenset({"", "null", "none", "nan", "n/a", "na", "nil", "-"})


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
    """Sanitiza lotes de cadenas CWE-1236 en paralelo con Rust o fallback Python."""
    if not values:
        return []
    if _sanitize_csv_batch_rs is not None:
        return _sanitize_csv_batch_rs(values)
    return [str(sanitize_csv_value(v)) for v in values]


def is_null_sentinel(value: str) -> bool:
    return value.strip().lower() in NULL_SENTINELS


def validate_email(email: str) -> bool:
    return bool(EMAIL_RE.match(email.strip()))


def mask_email_for_quarantine(email: object) -> str:
    """Enmascara correos antes de exportarlos a cuarentena para prevenir fugas PII (OWASP A02)."""
    if not isinstance(email, str):
        return "***"
    cleaned = email.strip()
    if "@" not in cleaned:
        return "***"
    local_part, _, domain = cleaned.partition("@")
    if not domain:
        return "***"
    prefix = local_part[:2] if len(local_part) >= 2 else "*"
    return f"{prefix}***@{domain}"


def validate_run_id(run_id: str) -> str:
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    return run_id


def validate_iso_date(date_str: str) -> date:
    if not isinstance(date_str, str) or not ISO_DATE_RE.match(date_str):
        raise ValueError(f"Fecha ISO-8601 inválida (YYYY-MM-DD): '{date_str}'")
    try:
        return date.fromisoformat(date_str)
    except ValueError as exc:
        raise ValueError(f"Fecha calendario inexistente: '{date_str}'") from exc


def parse_utc_timestamp(ts_str: str) -> datetime:
    cleaned = ts_str.strip()
    if not cleaned:
        raise ValueError("Timestamp vacío.")
    parsed = datetime.fromisoformat(cleaned.replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def safe_subpath(root: Path, *parts: str) -> Path:
    """Construye una subruta garantizando contención estricta dentro de root (CWE-22)."""
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def check_file_size(file_path: Path, max_mb: int) -> int:
    """Valida existencia, archivo regular y límite anti-DoS (OWASP A04 / CWE-400)."""
    if not file_path.exists() or not file_path.is_file():
        raise FileNotFoundError(f"Archivo fuente no encontrado: {file_path}")
    size_bytes = file_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Archivo fuente vacío: {file_path.name}")
    if size_bytes > max_mb * 1024 * 1024:
        raise ValueError(f"Archivo '{file_path.name}' excede MAX_INPUT_FILE_MB ({max_mb} MB).")
    return size_bytes


def hash_pii_email(email: str) -> str:
    """Pseudonimiza correos con SHA-256 determinístico (acelerado en Rust si está disponible)."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(email)
    return hashlib.sha256(email.strip().lower().encode("utf-8")).hexdigest()


def hash_pii_emails_batch(emails: Sequence[str]) -> list[str]:
    if not emails:
        return []
    if _hash_pii_batch_rs is not None:
        return _hash_pii_batch_rs(emails)
    return [hash_pii_email(e) for e in emails]


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()
