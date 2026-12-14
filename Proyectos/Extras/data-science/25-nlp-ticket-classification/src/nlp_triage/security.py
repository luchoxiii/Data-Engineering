"""Enmascaramiento PII en español (Email, Teléfono, DNI/CUIT, PAN Luhn, Secretos), CWE-1236, CWE-22 y SHA-256."""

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

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
CUIT_CUIL_RE = re.compile(r"(?i)\b(?:cuit|cuil)?\s*(?:20|23|24|27|30|33|34)[-.\s]?\d{8}[-.\s]?\d\b")
DNI_RE = re.compile(
    r"(?i)\b(?:d\.?n\.?i\.?|doc|documento|nif|rut)\s*[:#]?\s*\d{1,2}[.\s]?\d{3}[.\s]?\d{3}\b"
)
RAW_PAN_CANDIDATE_RE = re.compile(r"(?<![A-Za-z0-9])(?:\d[ -]?){13,19}(?![A-Za-z0-9])")
PHONE_RE = re.compile(
    r"(?<![A-Za-z0-9])(?:\+?\d{1,3}[\s.-]?(?:9[\s.-]?)?)?(?:\(?\d{2,4}\)?[\s.-]?)(?:15[\s.-]?)?\d{3,4}[\s.-]?\d{4}(?![A-Za-z0-9])"
)
SECRET_TOKEN_RE = re.compile(
    r"(?i)\b(?:bearer\s+[A-Za-z0-9._~+/-]{12,}|(?:sk|pk|ghp|gho|glpat|xoxb|xoxp)[-_][A-Za-z0-9]{12,}|AKIA[0-9A-Z]{16})\b"
)


def rust_acceleration_status() -> dict[str, bool]:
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
    """Pseudonimiza correos electrónicos con SHA-256 determinístico (acelerado en Rust si está instalado)."""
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


def _mask_pan_match(match: re.Match[str]) -> str:
    digits = re.sub(r"[^0-9]", "", match.group(0))
    if 13 <= len(digits) <= 19 and _luhn_valid(digits):
        return "[MASKED_PAN]"
    return match.group(0)


def mask_pii_spanish(text: str) -> tuple[str, int]:
    """Enmascara PII/secretos ANTES de vectorizar/entrenar/inferir y devuelve (texto_enmascarado, total_reemplazos)."""
    hits = 0

    def _sub(pat: re.Pattern[str], repl: str, src: str) -> str:
        nonlocal hits
        out, n = pat.subn(repl, src)
        hits += n
        return out

    cleaned = _sub(SECRET_TOKEN_RE, "[MASKED_SECRET]", text)
    cleaned = _sub(EMAIL_RE, "[MASKED_EMAIL]", cleaned)

    pan_hits = 0

    def _pan_cb(m: re.Match[str]) -> str:
        nonlocal pan_hits
        res = _mask_pan_match(m)
        if res == "[MASKED_PAN]":
            pan_hits += 1
        return res

    cleaned = RAW_PAN_CANDIDATE_RE.sub(_pan_cb, cleaned)
    hits += pan_hits
    cleaned = _sub(CUIT_CUIL_RE, "[MASKED_ID]", cleaned)
    cleaned = _sub(DNI_RE, "[MASKED_ID]", cleaned)
    cleaned = _sub(PHONE_RE, "[MASKED_PHONE]", cleaned)
    return cleaned, hits


def contains_unmasked_pii(text: str) -> bool:
    """Verifica que ningún correo, DNI/CUIT, PAN Luhn, teléfono o secreto haya sobrevivido al enmascaramiento."""
    if EMAIL_RE.search(text) or CUIT_CUIL_RE.search(text) or DNI_RE.search(text) or SECRET_TOKEN_RE.search(text):
        return True
    if PHONE_RE.search(text):
        return True
    for m in RAW_PAN_CANDIDATE_RE.finditer(text):
        digits = re.sub(r"[^0-9]", "", m.group(0))
        if 13 <= len(digits) <= 19 and _luhn_valid(digits):
            return True
    return False


def file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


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


def safe_subpath(root: Path, *parts: str) -> Path:
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate
