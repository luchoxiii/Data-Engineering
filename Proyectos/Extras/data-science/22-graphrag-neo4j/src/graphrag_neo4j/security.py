"""Controles OWASP LLM01 (Prompt Injection), CWE-943, CWE-1236, CWE-22, PII SHA-256 y Rust opcional."""

from __future__ import annotations

import concurrent.futures
import hashlib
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
ZERO_WIDTH_RE = re.compile(r"[\u200b-\u200f\u202a-\u202e\ufeff]")

PROMPT_INJECTION_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)ignore\s+(all\s+)?(previous|prior)\s+instructions"),
    re.compile(r"(?i)ignora\s+(todas\s+)?(las\s+)?instrucciones\s+(anteriores|previas)"),
    re.compile(r"(?i)olvida\s+(todas\s+)?(las\s+)?(reglas|instrucciones)"),
    re.compile(r"(?i)(reveal|show|print|revela|muestra)\s+(your\s+|el\s+|tu\s+)?system\s+prompt"),
    re.compile(r"(?i)override\s+(system|safety)\s+(rules|instructions)"),
    re.compile(r"(?i)(<\|system\|>|\[system\]|###\s*system\s*:)"),
    re.compile(r"(?i)\bdetach\s+delete\b"),
    re.compile(r"(?i)\bdrop\s+(database|index|constraint)\b"),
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
    """Pseudonimiza autores/emails con SHA-256 determinístico (acelerado en Rust si disponible)."""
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


def redact_pii_text(text: str) -> str:
    """Redacta emails, teléfonos, PANs Luhn y secretos/tokens antes de indexar, exportar o responder (OWASP LLM02/LLM06)."""
    cleaned = SECRET_TOKEN_RE.sub("[REDACTED_SECRET]", text)
    cleaned = EMAIL_RE.sub("[REDACTED_EMAIL]", cleaned)
    cleaned = RAW_PAN_CANDIDATE_RE.sub(_redact_pan_match, cleaned)
    cleaned = PHONE_RE.sub("[REDACTED_PHONE]", cleaned)
    return cleaned


def detect_prompt_or_cypher_injection(text: str) -> str | None:
    """Detecta intentos de OWASP LLM01 (ES/EN/Unicode/tags) o Cypher Injection (CWE-943)."""
    sanitized = ZERO_WIDTH_RE.sub("", text)
    for pat in PROMPT_INJECTION_PATTERNS:
        m = pat.search(sanitized)
        if m:
            return f"injection_pattern_detected: '{m.group(0)}'"
    return None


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
    if not SAFE_CYPHER_IDENT_RE.match(identifier):
        raise ValueError(f"Identificador Cypher inválido para {kind} (CWE-943): '{identifier}'")
    return identifier


def _is_forbidden_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Bloquea IPs privadas, loopback, link-local, multicast, reservadas, unspecified e IPv4-mapped IPv6."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return _is_forbidden_ip(ip.ipv4_mapped)
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def _resolve_and_validate_dns(host: str, port: int = 443, timeout_seconds: float = 3.0) -> list[str]:
    """Resuelve DNS con timeout acotado en modo fail-closed y bloquea cualquier IP privada/interna (CWE-918)."""
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(socket.getaddrinfo, host, port, type=socket.SOCK_STREAM)
    try:
        infos = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError as exc:
        executor.shutdown(wait=False, cancel_futures=True)
        raise ValueError(f"SSRF/DNS timeout resolviendo '{host}' (CWE-918).") from exc
    except OSError as exc:
        executor.shutdown(wait=False)
        raise ValueError(f"SSRF/DNS fail-closed: no se pudo resolver '{host}' (CWE-918: {type(exc).__name__}).") from exc
    else:
        executor.shutdown(wait=False)

    ips: list[str] = []
    for info in infos:
        ip_str = str(info[4][0])
        try:
            resolved_ip = ipaddress.ip_address(ip_str)
        except ValueError:
            continue
        if _is_forbidden_ip(resolved_ip):
            raise ValueError(
                f"SSRF bloqueado tras resolución DNS hacia IP privada/interna (CWE-918): '{host}' -> '{ip_str}'"
            )
        ips.append(ip_str)
    if not ips:
        raise ValueError(f"SSRF/DNS fail-closed: sin direcciones IP válidas para '{host}' (CWE-918).")
    return ips


def validate_https_llm_url(url: str, *, verify_dns: bool = False) -> str:
    """Bloquea URLs no-HTTPS, credenciales embebidas, puertos no-443, hosts internos y DNS rebinding (OWASP A10 / CWE-918)."""
    if any(ch in url for ch in ("\r", "\n", "\x00")):
        raise ValueError("LLM_ENDPOINT_URL contiene caracteres de control prohibidos (CWE-113/CWE-918).")
    parsed = urlparse(url)
    if parsed.scheme != "https" or not parsed.hostname:
        raise ValueError(f"LLM_ENDPOINT_URL debe usar HTTPS con host válido (CWE-918): '{url}'")
    if parsed.username or parsed.password:
        raise ValueError("LLM_ENDPOINT_URL no permite credenciales embebidas (OWASP A02/CWE-918).")
    if parsed.port not in (None, 443):
        raise ValueError(f"LLM_ENDPOINT_URL solo permite puerto HTTPS 443 (CWE-918): '{parsed.port}'")
    host = parsed.hostname.lower().strip().rstrip(".")
    blocked_cloud_hosts = {
        "localhost",
        "localhost.localdomain",
        "127.0.0.1",
        "::1",
        "0.0.0.0",
        "169.254.169.254",
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "instance-data",
    }
    if host in blocked_cloud_hosts or host.endswith((".local", ".internal", ".localhost", ".lan")):
        raise ValueError(f"SSRF bloqueado hacia host local/privado/metadata cloud (CWE-918): '{host}'")
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        if _is_forbidden_ip(ip):
            raise ValueError(f"SSRF bloqueado hacia IP privada/reservada (CWE-918): '{host}'")
    elif verify_dns:
        _resolve_and_validate_dns(host, port=parsed.port or 443)
    return url


def safe_subpath(root: Path, *parts: str) -> Path:
    base = root.resolve()
    for part in parts:
        if not SAFE_SEGMENT_RE.match(part) or part in (".", "..") or ".." in part:
            raise ValueError(f"Segmento de ruta inseguro (CWE-22): '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate
