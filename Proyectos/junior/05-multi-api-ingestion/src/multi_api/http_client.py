"""Cliente HTTP resiliente endurecido contra SSRF (OWASP A10), DNS rebinding, rate limits y DoS."""

from __future__ import annotations

import concurrent.futures
import ipaddress
import json
import socket
import time
from typing import Any
from urllib.parse import urlparse

import httpx

from multi_api.config import HTTPResilienceConfig
from multi_api.logger import get_logger

logger = get_logger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_AFTER_SECONDS = 30.0
BLOCKED_INTERNAL_HOSTS: frozenset[str] = frozenset(
    {
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
        "metadata.goog",
        "metadata",
        "instance-data",
    }
)


class SecurityValidationError(ValueError):
    """Error lanzado ante violaciones de seguridad (ej. intento de SSRF)."""


class APIClientError(RuntimeError):
    """Error lanzado cuando un endpoint REST falla tras agotar reintentos."""


def _safe_url_for_log(url: str) -> str:
    """Elimina query strings y fragmentos para evitar filtrar API keys en logs (CWE-532)."""
    parsed = urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def _is_forbidden_ip(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Bloquea IPs privadas, loopback, link-local, unspecified, reservadas e IPv4-mapped IPv6."""
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return _is_forbidden_ip(ip.ipv4_mapped)
    return (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_reserved
        or ip.is_multicast
        or ip.is_unspecified
    )


DNS_CACHE_TTL_SECONDS = 60.0


def resolve_and_validate_dns(hostname: str, timeout_seconds: float = 5.0) -> None:
    """Resuelve DNS con timeout acotado y rechaza si alguna IP destino es interna/privada (anti DNS-rebinding SSRF)."""
    executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    future = executor.submit(socket.getaddrinfo, hostname, 443, type=socket.SOCK_STREAM)
    try:
        infos = future.result(timeout=timeout_seconds)
    except concurrent.futures.TimeoutError as exc:
        executor.shutdown(wait=False, cancel_futures=True)
        raise APIClientError(f"Timeout resolviendo DNS para '{hostname}' (>{timeout_seconds:.1f}s)") from exc
    except OSError as exc:
        executor.shutdown(wait=False)
        raise APIClientError(f"Error resolviendo DNS para '{hostname}': {type(exc).__name__}") from exc
    else:
        executor.shutdown(wait=False)

    for _family, _socktype, _proto, _canonname, sockaddr in infos:
        ip_str = str(sockaddr[0])
        try:
            ip = ipaddress.ip_address(ip_str)
        except ValueError:
            continue
        if _is_forbidden_ip(ip):
            raise SecurityValidationError(
                f"[OWASP A10] Host '{hostname}' resolvió a IP interna/prohibida (anti-SSRF): '{ip_str}'"
            )


def validate_endpoint_url(
    url: str,
    allowed_hosts: frozenset[str],
    *,
    verify_dns: bool = False,
) -> str:
    """Valida URL contra SSRF (OWASP A10 / CWE-918), puertos no estándar y CRLF (CWE-113)."""
    if any(ch in url for ch in ("\r", "\n", "\x00")):
        raise SecurityValidationError("[OWASP A03/CWE-113] Caracteres de control no permitidos en URL.")
    if not allowed_hosts:
        raise SecurityValidationError(
            "[OWASP A10] ALLOWED_API_HOSTS no puede estar vacío (política fail-closed)."
        )
    parsed = urlparse(url)
    if parsed.scheme.lower() != "https":
        raise SecurityValidationError(f"[OWASP A10] Solo se permiten URLs HTTPS: '{_safe_url_for_log(url)}'")
    if parsed.username or parsed.password:
        raise SecurityValidationError(
            f"[OWASP A02/A10] No se permiten credenciales embebidas en la URL: '{parsed.hostname}'"
        )
    if parsed.port not in (None, 443):
        raise SecurityValidationError(
            f"[OWASP A10] Puerto no permitido en endpoint HTTPS (solo 443): '{parsed.port}'"
        )
    hostname = (parsed.hostname or "").lower().strip().rstrip(".")
    if not hostname:
        raise SecurityValidationError("La URL del endpoint no contiene hostname válido.")

    # Bloquea direcciones IP directas privadas, loopback, link-local, unspecified e IPv4-mapped IPv6
    # Nota: el chequeo va FUERA de `except ValueError` porque SecurityValidationError hereda de ValueError.
    try:
        ip = ipaddress.ip_address(hostname)
    except ValueError:
        ip = None  # Es un nombre DNS, se valida contra allowlist abajo

    if ip is not None and _is_forbidden_ip(ip):
        raise SecurityValidationError(
            f"[OWASP A10] Dirección IP interna/restringida bloqueada (anti-SSRF): '{hostname}'"
        )

    if hostname in BLOCKED_INTERNAL_HOSTS:
        raise SecurityValidationError(
            f"[OWASP A10] Host interno bloqueado (anti-SSRF): '{hostname}'"
        )

    normalized_allowlist = frozenset(h.lower().strip().rstrip(".") for h in allowed_hosts)
    if hostname not in normalized_allowlist:
        raise SecurityValidationError(
            f"[OWASP A10] Host '{hostname}' fuera de ALLOWED_API_HOSTS: {sorted(normalized_allowlist)}"
        )

    if verify_dns:
        resolve_and_validate_dns(hostname)

    return url


class ResilientHTTPClient:
    """Cliente HTTP con allowlist + DNS anti-SSRF, rate limiting, Retry-After, backoff y streaming acotado."""

    def __init__(
        self,
        config: HTTPResilienceConfig,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.config = config
        self._has_custom_transport = transport is not None
        self._last_request_ts: float = 0.0
        self._dns_validated_until: dict[str, float] = {}
        connect_t = min(5.0, config.timeout_seconds)
        self._client = httpx.Client(
            timeout=httpx.Timeout(
                connect=connect_t,
                read=config.timeout_seconds,
                write=connect_t,
                pool=connect_t,
            ),
            verify=True,
            follow_redirects=False,  # Previene bypass de allowlist SSRF por redirección 302
            transport=transport,
            headers={"User-Agent": "multi-api-ingestion/1.0"},
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> ResilientHTTPClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def _throttle(self) -> None:
        if self.config.min_interval_seconds <= 0:
            return
        elapsed = time.monotonic() - self._last_request_ts
        remaining = self.config.min_interval_seconds - elapsed
        if self._last_request_ts > 0 and remaining > 0:
            time.sleep(remaining)

    def _read_bounded_body(self, response: httpx.Response, safe_url: str) -> bytes:
        """Lee la respuesta en streaming abortando inmediatamente si supera max_response_bytes (CWE-400)."""
        limit = self.config.max_response_bytes
        content_len = response.headers.get("Content-Length")
        if content_len:
            try:
                if int(content_len.strip()) > limit:
                    raise APIClientError(
                        f"[OWASP A04] Respuesta de {safe_url} excede el límite de {limit} bytes (Content-Length)."
                    )
            except ValueError:
                pass

        buf = bytearray()
        for chunk in response.iter_bytes():
            buf.extend(chunk)
            if len(buf) > limit:
                raise APIClientError(
                    f"[OWASP A04] Respuesta de {safe_url} excede el límite de {limit} bytes."
                )
        return bytes(buf)

    def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        validate_endpoint_url(
            url,
            self.config.allowed_hosts,
            verify_dns=False,
        )
        if not self._has_custom_transport:
            hostname = (urlparse(url).hostname or "").lower().strip().rstrip(".")
            now_mono = time.monotonic()
            if self._dns_validated_until.get(hostname, 0.0) <= now_mono:
                resolve_and_validate_dns(hostname, timeout_seconds=min(5.0, self.config.timeout_seconds))
                self._dns_validated_until[hostname] = now_mono + DNS_CACHE_TTL_SECONDS
        if headers:
            for k, v in headers.items():
                if any(ch in str(k) or ch in str(v) for ch in ("\r", "\n", "\x00")):
                    raise SecurityValidationError(
                        "[OWASP A03/CWE-113] Caracteres de control prohibidos en cabecera HTTP."
                    )
        safe_url = _safe_url_for_log(url)
        last_exc: Exception | None = None
        deadline = time.monotonic() + max(self.config.timeout_seconds * self.config.max_retries, 15.0)

        for attempt in range(1, self.config.max_retries + 1):
            if attempt > 1 and time.monotonic() >= deadline:
                break
            self._throttle()
            self._last_request_ts = time.monotonic()
            try:
                with self._client.stream("GET", url, params=params, headers=headers) as response:
                    status = response.status_code

                    if status in RETRYABLE_STATUS_CODES:
                        retry_after = self._parse_retry_after(response.headers.get("Retry-After"))
                        delay = (
                            retry_after
                            if retry_after is not None
                            else self.config.backoff_seconds * (2 ** (attempt - 1))
                        )
                        logger.warning(
                            "HTTP %d en %s (intento %d/%d). Reintentando en %.2fs...",
                            status,
                            safe_url,
                            attempt,
                            self.config.max_retries,
                            delay,
                        )
                        last_exc = APIClientError(f"HTTP {status} en {safe_url}")
                        if attempt < self.config.max_retries:
                            time.sleep(delay)
                            continue
                        raise last_exc

                    if 300 <= status < 400:
                        raise SecurityValidationError(
                            f"[OWASP A10] Redirección HTTP {status} bloqueada para prevenir SSRF: {safe_url}"
                        )

                    if status >= 400:
                        raise APIClientError(f"Error HTTP no recuperable {status} en {safe_url}")

                    raw_bytes = self._read_bounded_body(response, safe_url)

                try:
                    data = json.loads(raw_bytes.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as exc:
                    raise APIClientError(
                        f"Respuesta JSON malformada o demasiado profunda (CWE-674) desde {safe_url}: {type(exc).__name__}"
                    ) from exc
                if not isinstance(data, dict):
                    raise APIClientError(f"Se esperaba un objeto JSON desde {safe_url}.")
                return data

            except (SecurityValidationError, APIClientError):
                raise
            except (httpx.TimeoutException, httpx.NetworkError, httpx.TransportError) as exc:
                last_exc = exc
                delay = self.config.backoff_seconds * (2 ** (attempt - 1))
                logger.warning(
                    "Error de red/timeout en %s (intento %d/%d): %s",
                    safe_url,
                    attempt,
                    self.config.max_retries,
                    type(exc).__name__,
                )
                if attempt < self.config.max_retries:
                    time.sleep(delay)
            except Exception as exc:
                raise APIClientError(f"Error inesperado consultando {safe_url}: {type(exc).__name__}") from exc

        raise APIClientError(
            f"Fallo definitivo consultando {safe_url} tras {self.config.max_retries} intentos: {type(last_exc).__name__}"
        ) from last_exc

    @staticmethod
    def _parse_retry_after(header_value: str | None) -> float | None:
        if not header_value:
            return None
        try:
            seconds = float(header_value.strip())
            return max(0.0, min(seconds, MAX_RETRY_AFTER_SECONDS))
        except ValueError:
            return None
