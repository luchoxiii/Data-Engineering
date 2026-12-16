"""Controles OWASP (CWE-1236, CWE-22, CWE-943), pseudonimización PII SHA-256 y aceleración Rust opcional."""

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
SAFE_CYPHER_IDENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_]{0,62}$")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
PHONE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:\+?\d{1,3}[\s.-]?(?:9[\s.-]?)?)?(?:\(?\d{2,4}\)?[\s.-]?)(?:15[\s.-]?)?\d{3,4}[\s.-]?\d{4}(?![A-Za-z0-9])"
)
RAW_PAN_CANDIDATE_RE = re.compile(r"(?<![A-Za-z0-9])(?:\d[ -]?){13,19}(?![A-Za-z0-9])")
SECRET_TOKEN_RE = re.compile(
    r"(?i)\b(?:bearer\s+[A-Za-z0-9._~+/-]{12,}|(?:sk|pk|ghp|gho|glpat|xoxb|xoxp)[-_][A-Za-z0-9]{12,}|AKIA[0-9A-Z]{16})\b"
)


def rust_acceleration_status() -> dict[str, bool]:
    """Informa qué aceleradores nativos Rust están activos en el runtime."""
    try:
        import orjson  # noqa: F401

        has_orjson = True
    except (ImportError, OSError):
        has_orjson = False
    return {
        "orjson": has_orjson,
        "portfolio_fast_core": _hash_pii_email_rs is not None,
    }


def hash_pii_email(email: str) -> str:
    """Pseudonimiza correos electrónicos con SHA-256 determinístico (acelerado en Rust si disponible)."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(email)
    return hashlib.sha256(email.strip().lower().encode("utf-8")).hexdigest()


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


def _redact_pan_match(match: re.Match[str]) -> str:
    digits = re.sub(r"[^0-9]", "", match.group(0))
    if 13 <= len(digits) <= 19 and _luhn_valid(digits):
        return "[REDACTED_PAN]"
    return match.group(0)


def redact_pii_for_quarantine(text: str) -> str:
    """Enmascara emails, teléfonos, PANs Luhn y secretos/tokens antes de persistir en cuarentena."""
    cleaned = SECRET_TOKEN_RE.sub("[REDACTED_SECRET]", text)
    cleaned = EMAIL_RE.sub("[REDACTED_EMAIL]", cleaned)
    cleaned = RAW_PAN_CANDIDATE_RE.sub(_redact_pan_match, cleaned)
    cleaned = PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
    return cleaned[:400]


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) ante espacios/saltos Unicode."""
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


def validate_cypher_identifier(identifier: str, kind: str = "identifier") -> str:
    """Valida identificadores de grafo (labels, relaciones, proyecciones) contra Cypher Injection (CWE-943)."""
    if not SAFE_CYPHER_IDENT_RE.match(identifier):
        raise ValueError(f"Identificador Cypher inválido para {kind} (CWE-943): '{identifier}'")
    return identifier


def safe_subpath(root: Path, *parts: str) -> Path:
    """Construye subrutas garantizando contención estricta dentro de root (OWASP CWE-22)."""
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate
