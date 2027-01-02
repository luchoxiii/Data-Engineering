"""Controles OWASP Top 10 (RBAC A01, A02 Secrets, SHA-256 PII, Luhn anti-PAN, A03 SQLi, A08 SHA-256, A09 Log Forging, A10 SSRF, CWE-22/59, CWE-1236) con Rust opcional."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import re
import socket
from pathlib import Path
from typing import Sequence
from urllib.parse import urlparse

try:
    from portfolio_fast_core import (
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except (ImportError, OSError):  # pragma: no cover - fallback a Python puro
    _hash_pii_email_rs = None
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{2,63}$")
SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
SAFE_SHA256_HEX_RE = re.compile(r"^[0-9a-f]{64}$")
_CONTROL_CHARS_RE = re.compile(r"[\x00-\x1f\x7f]")
_CGNAT_NET = ipaddress.ip_network("100.64.0.0/10")

EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
RAW_PAN_CANDIDATE_RE = re.compile(r"(?<![A-Za-z0-9])(?:\d[ -]?){13,19}(?![A-Za-z0-9])")
SECRET_TOKEN_RE = re.compile(
    r"(?i)\b(?:bearer\s+[A-Za-z0-9._~+/-]{12,}|(?:sk|pk|ghp|gho|glpat|xoxb|xoxp)[-_][A-Za-z0-9]{12,}|AKIA[0-9A-Z]{16})\b"
)
HARDCODED_SECRET_RE = re.compile(
    r"(?i)(?:"
    r"-----BEGIN\s+(?:RSA\s+|EC\s+|DSA\s+|OPENSSH\s+)?PRIVATE\s+KEY-----"
    r"|\bAKIA[0-9A-Z]{16}\b"
    r"|\b(?:sk|pk|ghp|gho|glpat|xoxb|xoxp)[-_][A-Za-z0-9]{12,}\b"
    r"|\bbearer\s+[A-Za-z0-9._~+/-]{12,}\b"
    r"|\b(?:api_key|apikey|secret_key|access_token|auth_token|password|passwd)\s*[:=]\s*['\"]?(?!replace_|change_me|\*+)[A-Za-z0-9._~+/=-]{8,}['\"]?"
    r")"
)

# Política RBAC estricta Deny-by-Default (OWASP A01)
RBAC_POLICY: dict[str, frozenset[str]] = {
    "bi_analyst": frozenset({"read_dynamic_tables", "read_gold"}),
    "data_engineer": frozenset(
        {"read_dynamic_tables", "read_gold", "run_elt", "read_quarantine_redacted"}
    ),
    "admin": frozenset(
        {
            "read_dynamic_tables",
            "read_gold",
            "run_elt",
            "read_quarantine_redacted",
            "manage_governance",
        }
    ),
}


def rust_acceleration_status() -> dict[str, bool]:
    return {"portfolio_fast_core": _hash_pii_email_rs is not None}


def authorize_action(role: str, action: str) -> None:
    """Evalúa RBAC Deny-by-Default (OWASP A01); deniega cualquier rol desconocido o acción no explícita."""
    role_key = role.strip().lower()
    allowed = RBAC_POLICY.get(role_key)
    if allowed is None or action not in allowed:
        raise PermissionError(f"Acceso denegado por RBAC Deny-by-Default: role={role!r}, action={action!r}")


def scan_for_secrets(text: str) -> list[str]:
    """Escanea texto en busca de credenciales o llaves privadas hardcodeadas (OWASP A02 / CWE-798)."""
    findings: list[str] = []
    for match in HARDCODED_SECRET_RE.finditer(text):
        token = match.group(0)
        upper = token.upper()
        if "PRIVATE KEY" in upper:
            findings.append("PRIVATE_KEY_BLOCK")
        elif upper.startswith("AKIA"):
            findings.append(f"AWS_ACCESS_KEY:{token[:6]}***")
        elif upper.startswith("BEARER "):
            findings.append("BEARER_TOKEN:[REDACTED]")
        else:
            prefix = token.split("=", 1)[0].split(":", 1)[0].strip()[:16]
            findings.append(f"HARDCODED_SECRET:{prefix}***")
    return findings


def hash_pii_email(email: str) -> str:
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


def contains_pan_luhn(text: str) -> bool:
    for m in RAW_PAN_CANDIDATE_RE.finditer(text):
        digits = re.sub(r"[^0-9]", "", m.group(0))
        if 13 <= len(digits) <= 19 and _luhn_valid(digits):
            return True
    return False


def redact_pii_text(text: str) -> str:
    cleaned = SECRET_TOKEN_RE.sub("[REDACTED_SECRET]", text)
    cleaned = EMAIL_RE.sub("[REDACTED_EMAIL]", cleaned)

    def _pan_cb(m: re.Match[str]) -> str:
        digits = re.sub(r"[^0-9]", "", m.group(0))
        if 13 <= len(digits) <= 19 and _luhn_valid(digits):
            return "[REDACTED_PAN]"
        return m.group(0)

    return RAW_PAN_CANDIDATE_RE.sub(_pan_cb, cleaned)


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) preservando números negativos puros."""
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
    """Protege rutas contra Path Traversal (CWE-22) y Symlink Escape (CWE-59)."""
    base = root.resolve()
    cur = base
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
        cur = cur / part
        if cur.is_symlink():
            raise ValueError(f"Symlink no permitido (CWE-59): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def validate_run_id(run_id: str) -> str:
    cleaned = run_id.strip()
    if not SAFE_RUN_ID_RE.match(cleaned):
        raise ValueError(f"run_id inválido: '{run_id}'")
    return cleaned


def validate_sql_identifier(identifier: str) -> str:
    """Valida un identificador SQL contra lista blanca estricta (OWASP A03 / CWE-89)."""
    if not isinstance(identifier, str):
        raise ValueError("Identificador SQL inválido (CWE-89): se esperaba str")
    cleaned = identifier.strip()
    if not SAFE_SQL_IDENT_RE.match(cleaned):
        raise ValueError(f"Identificador SQL inseguro (CWE-89): {identifier!r}")
    return cleaned


def sha256_file(path: Path) -> str:
    """Calcula el digest SHA-256 en streaming de un archivo (OWASP A08)."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def verify_file_sha256(path: Path, expected_hex: str) -> bool:
    """Verifica integridad SHA-256 usando comparación en tiempo constante (OWASP A08 / CWE-208)."""
    expected = expected_hex.strip().lower()
    if not SAFE_SHA256_HEX_RE.match(expected):
        return False
    return hmac.compare_digest(sha256_file(path).lower(), expected)


def sanitize_log_text(text: str, max_len: int = 512) -> str:
    """Neutraliza CRLF/Log Forging y caracteres de control antes de escribir logs (OWASP A09 / CWE-117)."""
    if max_len < 1:
        raise ValueError("max_len debe ser >= 1")
    cleaned = text.replace("\r", "\\r").replace("\n", "\\n").replace("\t", "\\t").replace("\x00", "")
    cleaned = _CONTROL_CHARS_RE.sub("", cleaned)
    return cleaned[:max_len]


def _is_blocked_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    ):
        return True
    if isinstance(ip, ipaddress.IPv4Address) and ip in _CGNAT_NET:
        return True
    return False


def validate_outbound_url(
    url: str,
    allowed_hosts: frozenset[str] | None = None,
    resolve_dns: bool = False,
) -> str:
    """Valida URL saliente contra SSRF (OWASP A10 / CWE-918): solo HTTPS, sin userinfo ni IPs privadas/metadata."""
    cleaned = url.strip()
    if not cleaned or any(ch in cleaned for ch in ("\r", "\n", "\x00", " ")):
        raise ValueError("URL saliente inválida o con caracteres de control (CWE-918)")
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() != "https":
        raise ValueError(f"Esquema no permitido (solo https, CWE-918): {parsed.scheme!r}")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ValueError("Credenciales embebidas (userinfo @) no permitidas en URL (CWE-918)")
    hostname = (parsed.hostname or "").strip().lower().rstrip(".")
    if not hostname:
        raise ValueError("Hostname vacío en URL saliente (CWE-918)")
    if (
        hostname == "localhost"
        or hostname.endswith(".localhost")
        or hostname.endswith(".local")
        or hostname.endswith(".internal")
    ):
        raise ValueError(f"Host local/interno bloqueado por SSRF Guard (CWE-918): {hostname!r}")

    try:
        literal_ip = ipaddress.ip_address(hostname)
    except ValueError:
        literal_ip = None

    if literal_ip is not None and _is_blocked_ip(literal_ip):
        raise ValueError(f"IP privada/loopback/metadata bloqueada por SSRF Guard (CWE-918): {hostname!r}")

    if allowed_hosts is not None:
        normalized_allow = {h.strip().lower().rstrip(".") for h in allowed_hosts}
        if hostname not in normalized_allow:
            raise ValueError(f"Host fuera de la lista blanca SSRF (CWE-918): {hostname!r}")

    if resolve_dns:
        try:
            infos = socket.getaddrinfo(hostname, parsed.port or 443, type=socket.SOCK_STREAM)
        except OSError as exc:
            raise ValueError(f"No se pudo resolver DNS para host saliente (CWE-918): {hostname!r}") from exc
        for info in infos:
            addr = info[4][0]
            ip_obj = ipaddress.ip_address(addr.split("%", 1)[0])
            if _is_blocked_ip(ip_obj):
                raise ValueError(f"Resolución DNS apuntó a IP privada/metadata (CWE-918): {addr!r}")

    return cleaned
