"""Controles OWASP para DataOps: CWE-1236, CWE-22, CWE-400, A02 PII, A10 SSRF y validación estricta."""

from __future__ import annotations

import concurrent.futures
import hashlib
import ipaddress
import re
import socket
from datetime import date
from pathlib import Path
from typing import Sequence
from urllib.parse import urlparse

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
    """Informa si el módulo nativo Rust `portfolio_fast_core` está activo."""
    return {"portfolio_fast_core": _hash_pii_batch_rs is not None}

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]{1,64}@[A-Za-z0-9.-]{1,253}\.[A-Za-z]{2,24}$")
NULL_SENTINELS: frozenset[str] = frozenset({"", "null", "none", "nan", "n/a", "na", "nil", "-"})
BLOCKED_HOST_SUFFIXES: tuple[str, ...] = (".local", ".internal", ".localhost", ".lan", ".home")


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
    """Sanitiza un lote de cadenas CWE-1236 usando Rust paralelo si está disponible."""
    if not values:
        return []
    if _sanitize_csv_batch_rs is not None:
        return _sanitize_csv_batch_rs(values)
    return [str(sanitize_csv_value(v)) for v in values]


def is_null_sentinel(value: str) -> bool:
    """Detecta valores nulos textuales ('null', 'N/A', 'none', 'nan', vacío)."""
    return value.strip().lower() in NULL_SENTINELS


def validate_email(email: str) -> bool:
    """Valida estructura mínima de correo electrónico evitando entradas degeneradas como '@'."""
    return bool(EMAIL_RE.match(email.strip()))


def mask_email_for_quarantine(email: object) -> str:
    """Enmascara correos antes de exportarlos a cuarentena para prevenir fugas de PII (OWASP A02)."""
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


def _is_forbidden_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Bloquea IPs privadas, loopback, link-local, multicast, reservadas, unspecified e IPv4-mapped IPv6."""
    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped
    return (
        ip_obj.is_private
        or ip_obj.is_loopback
        or ip_obj.is_link_local
        or ip_obj.is_multicast
        or ip_obj.is_reserved
        or ip_obj.is_unspecified
    )


def resolve_and_validate_webhook_dns(
    host: str,
    port: int = 443,
    timeout_seconds: float = 3.0,
) -> list[str]:
    """Resuelve DNS con timeout acotado y rechaza si alguna IP destino es privada/interna (anti DNS-rebinding SSRF)."""
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(socket.getaddrinfo, host, port, type=socket.SOCK_STREAM)
    try:
        infos = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError as exc:
        executor.shutdown(wait=False, cancel_futures=True)
        raise ValueError(
            f"ALERT_WEBHOOK_URL bloqueado por timeout DNS (OWASP A10): '{host}' (>{timeout_seconds:.1f}s)"
        ) from exc
    except OSError as exc:
        executor.shutdown(wait=False)
        raise ValueError(
            f"ALERT_WEBHOOK_URL bloqueado: no se pudo resolver DNS para '{host}' ({type(exc).__name__})"
        ) from exc
    else:
        executor.shutdown(wait=False)

    resolved_ips: list[str] = []
    for _family, _socktype, _proto, _canonname, sockaddr in infos:
        ip_str = str(sockaddr[0])
        try:
            ip_obj = ipaddress.ip_address(ip_str)
        except ValueError:
            continue
        if _is_forbidden_ip(ip_obj):
            raise ValueError(
                f"ALERT_WEBHOOK_URL bloqueado por SSRF (DNS resolvió a IP no pública): '{host}' -> '{ip_str}'"
            )
        resolved_ips.append(ip_str)
    if not resolved_ips:
        raise ValueError(f"ALERT_WEBHOOK_URL bloqueado: DNS sin direcciones válidas para '{host}'.")
    return resolved_ips


def validate_webhook_url(url: str, *, verify_dns: bool = False) -> str:
    """Valida ALERT_WEBHOOK_URL contra SSRF (OWASP A10): solo HTTPS público, sin IPs internas ni DNS rebinding."""
    cleaned = url.strip()
    if not cleaned:
        return ""
    if any(ch in cleaned for ch in ("\r", "\n", "\x00")):
        raise ValueError("ALERT_WEBHOOK_URL inseguro (OWASP A03/CWE-113): caracteres de control no permitidos.")
    parsed = urlparse(cleaned)
    if parsed.scheme.lower() != "https":
        raise ValueError("ALERT_WEBHOOK_URL inseguro (OWASP A10): solo se permite esquema https://.")
    if parsed.username or parsed.password:
        raise ValueError("ALERT_WEBHOOK_URL inseguro (OWASP A10): no se permiten credenciales embebidas.")
    if parsed.port not in (None, 443):
        raise ValueError(f"ALERT_WEBHOOK_URL inseguro (OWASP A10): solo se permite puerto 443 (recibido: {parsed.port}).")
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host or host == "localhost" or any(host.endswith(sfx) for sfx in BLOCKED_HOST_SUFFIXES):
        raise ValueError(f"ALERT_WEBHOOK_URL bloqueado por SSRF (host local/interno): '{host}'")
    try:
        ip_obj = ipaddress.ip_address(host)
    except ValueError:
        ip_obj = None
    if ip_obj is not None:
        if _is_forbidden_ip(ip_obj):
            raise ValueError(f"ALERT_WEBHOOK_URL bloqueado por SSRF (IP no pública): '{host}'")
    elif verify_dns:
        resolve_and_validate_webhook_dns(host, port=parsed.port or 443)
    return cleaned


def validate_run_id(run_id: str) -> str:
    """Valida run_id con allowlist estricta (OWASP A01 / CWE-22)."""
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    return run_id


def normalize_run_id(raw_run_id: str, fallback: str) -> str:
    """Normaliza run_ids externos (ej. Airflow `scheduled__2025-03-01T06:00:00+00:00`) a formato seguro CWE-22."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]+", "_", (raw_run_id or "").strip()).strip("_")
    candidate = cleaned[:64] if cleaned else fallback[:64]
    return validate_run_id(candidate)


def validate_iso_date(date_str: str) -> date:
    """Valida formato ISO-8601 estricto YYYY-MM-DD (previene inyección en rutas y SQL)."""
    if not isinstance(date_str, str) or not ISO_DATE_RE.match(date_str):
        raise ValueError(f"Fecha lógica inválida (esperado YYYY-MM-DD): '{date_str}'")
    try:
        return date.fromisoformat(date_str)
    except ValueError as exc:
        raise ValueError(f"Fecha calendario inexistente: '{date_str}'") from exc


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
    """Valida existencia, archivo regular y límite de tamaño anti-DoS (OWASP A04 / CWE-400)."""
    if not file_path.exists() or not file_path.is_file():
        raise FileNotFoundError(f"Archivo de entrada no encontrado: {file_path}")
    size_bytes = file_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Archivo de entrada vacío: {file_path.name}")
    if size_bytes > max_mb * 1024 * 1024:
        raise ValueError(
            f"Archivo '{file_path.name}' excede el límite MAX_INPUT_FILE_MB ({max_mb} MB)."
        )
    return size_bytes


def hash_pii_email(email: str) -> str:
    """Seudonimiza correos con SHA-256 determinístico (OWASP A02, acelerado con Rust si está instalado)."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(email)
    return hashlib.sha256(email.strip().lower().encode("utf-8")).hexdigest()


def hash_pii_emails_batch(emails: Sequence[str]) -> list[str]:
    """Seudonimiza un lote de correos con SHA-256 paralelo en Rust o fallback Python."""
    if not emails:
        return []
    if _hash_pii_batch_rs is not None:
        return _hash_pii_batch_rs(emails)
    return [hash_pii_email(e) for e in emails]
