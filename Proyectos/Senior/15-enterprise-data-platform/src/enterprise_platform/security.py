"""Controles OWASP/PCI/GDPR: CWE-22, CWE-1236, Luhn anti-PAN, SHA-256 PII, RBAC Deny-by-Default y Rust opcional."""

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
PAN_CANDIDATE_RE = re.compile(r"(?<!\d)(?:\d[ -]?){13,19}(?!\d)")

HARDCODED_SECRET_RE = re.compile(
    r"(?:AKIA[0-9A-Z]{16}|-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|"
    r"(?:ghp|gho|glpat|xoxb|xoxp|sk|pk)_[A-Za-z0-9]{16,}|"
    r"AIza[0-9A-Za-z_-]{35}|"
    r"(?i:aws_secret_access_key|password|api_key|client_secret)\s*[:=]\s*['\"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{8,}['\"])"
)

# RBAC Deny-by-Default: acciones explícitamente permitidas por rol
RBAC_PERMISSIONS: dict[str, frozenset[str]] = {
    "analyst": frozenset({"read_gold", "read_masked_silver", "read_finops"}),
    "engineer": frozenset({"read_gold", "read_masked_silver", "read_finops", "run_pipeline", "read_dlq"}),
    "admin": frozenset({"read_gold", "read_masked_silver", "read_unmasked_pii", "read_finops", "run_pipeline", "read_dlq"}),
}


def rust_acceleration_status() -> dict[str, bool]:
    return {"portfolio_fast_core": _sanitize_csv_batch_rs is not None}


def authorize_action(role: str, action: str) -> None:
    """Evalúa RBAC en modo Deny-by-Default; lanza PermissionError ante rol o permiso no autorizado."""
    normalized = role.strip().lower()
    allowed = RBAC_PERMISSIONS.get(normalized)
    if allowed is None or action not in allowed:
        raise PermissionError(f"Acceso denegado (RBAC Deny-by-Default): role='{role}', action='{action}'")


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


def hash_pii(value: str) -> str:
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(value)
    return hashlib.sha256(value.strip().lower().encode("utf-8")).hexdigest()


def mask_email(email: str) -> str:
    clean = email.strip().lower()
    if "@" not in clean:
        return "***"
    local, domain = clean.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else "*"
    return f"{prefix}***@{domain}"


def _luhn_valid(digits: str) -> bool:
    if not digits.isdigit() or not (13 <= len(digits) <= 19):
        return False
    total = 0
    reverse_digits = digits[::-1]
    for idx, ch in enumerate(reverse_digits):
        n = int(ch)
        if idx % 2 == 1:
            n *= 2
            if n > 9:
                n -= 9
        total += n
    return total % 10 == 0


def contains_pan_card(text: str) -> bool:
    """Detecta posibles números de tarjeta PCI-DSS mediante regex + dígito verificador Luhn."""
    if not text:
        return False
    for match in PAN_CANDIDATE_RE.finditer(text):
        digits = re.sub(r"\D", "", match.group(0))
        if _luhn_valid(digits):
            return True
    return False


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


def scan_for_secrets(text: str) -> list[str]:
    hits: list[str] = []
    for idx, line in enumerate(text.splitlines(), start=1):
        if HARDCODED_SECRET_RE.search(line) and "getenv" not in line and "env_var(" not in line and "${" not in line:
            hits.append(f"line {idx}")
    return hits
