"""Cliente HTTP resiliente endurecido contra SSRF (OWASP A10), rate limits y DoS."""

from __future__ import annotations

import ipaddress
import time
from typing import Any
from urllib.parse import urlparse

import httpx

from multi_api.config import HTTPResilienceConfig
from multi_api.logger import get_logger

logger = get_logger(__name__)

RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({429, 500, 502, 503, 504})
MAX_RETRY_AFTER_SECONDS = 30.0


class SecurityValidationError(ValueError):
    """Error lanzado ante violaciones de seguridad (ej. intento de SSRF)."""


class APIClientError(RuntimeError):
    """Error lanzado cuando un endpoint REST falla tras agotar reintentos."""


def _safe_url_for_log(url: str) -> str:
    """Elimina query strings y fragmentos para evitar filtrar API keys en logs (CWE-532)."""
    parsed = urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}{parsed.path}"


def validate_endpoint_url(url: str, allowed_hosts: frozenset[str]) -> str:
    """Valida URL contra SSRF (OWASP A10 / CWE-918) y CRLF (CWE-113)."""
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
    hostname = (parsed.hostname or "").lower().strip()
    if not hostname:
        raise SecurityValidationError("La URL del endpoint no contiene hostname válido.")

    # Bloquea direcciones IP directas privadas, loopback, link-local (ej. 169.254.169.254 metadata)
    try:
        ip = ipaddress.ip_address(hostname)
        if ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved or ip.is_multicast:
            raise SecurityValidationError(
                f"[OWASP A10] Dirección IP interna/restringida bloqueada (anti-SSRF): '{hostname}'"
            )
    except ValueError:
        pass  # Es un nombre DNS, se valida contra allowlist abajo

    if hostname in {"localhost", "metadata.google.internal"}:
        raise SecurityValidationError(
            f"[OWASP A10] Host interno bloqueado (anti-SSRF): '{hostname}'"
        )

    if hostname not in allowed_hosts:
        raise SecurityValidationError(
            f"[OWASP A10] Host '{hostname}' fuera de ALLOWED_API_HOSTS: {sorted(allowed_hosts)}"
        )

    return url


class ResilientHTTPClient:
    """Cliente HTTP con allowlist anti-SSRF, rate limiting, Retry-After, backoff y tope de tamaño."""

    def __init__(
        self,
        config: HTTPResilienceConfig,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.config = config
        self._last_request_ts: float = 0.0
        self._client = httpx.Client(
            timeout=httpx.Timeout(config.timeout_seconds),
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

    def get_json(
        self,
        url: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        validate_endpoint_url(url, self.config.allowed_hosts)
        if headers:
            for k, v in headers.items():
                if any(ch in str(k) or ch in str(v) for ch in ("\r", "\n", "\x00")):
                    raise SecurityValidationError(
                        "[OWASP A03/CWE-113] Caracteres de control prohibidos en cabecera HTTP."
                    )
        safe_url = _safe_url_for_log(url)
        last_exc: Exception | None = None

        for attempt in range(1, self.config.max_retries + 1):
            self._throttle()
            self._last_request_ts = time.monotonic()
            try:
                response = self._client.get(url, params=params, headers=headers)
                status = response.status_code

                if status in RETRYABLE_STATUS_CODES:
                    retry_after = self._parse_retry_after(response.headers.get("Retry-After"))
                    delay = retry_after if retry_after is not None else self.config.backoff_seconds * (2 ** (attempt - 1))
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

                if len(response.content) > self.config.max_response_bytes:
                    raise APIClientError(
                        f"[OWASP A04] Respuesta de {safe_url} excede el límite de "
                        f"{self.config.max_response_bytes} bytes."
                    )

                data = response.json()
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
