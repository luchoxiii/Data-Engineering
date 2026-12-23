"""Pruebas de seguridad OWASP (A10 SSRF, A02 Secrets/TLS, A04 DoS, A05 Containers)."""

from __future__ import annotations

from pathlib import Path

import httpx
import pytest

from multi_api.config import (
    APICredentials,
    BigQueryConfig,
    HTTPResilienceConfig,
    PostgresConfig,
    load_config,
)
from multi_api.connectors.catalog_api import CatalogAPIConnector
from multi_api.http_client import (
    APIClientError,
    ResilientHTTPClient,
    SecurityValidationError,
    validate_endpoint_url,
)
from multi_api.logger import redact_headers

PROJECT_ROOT = Path(__file__).resolve().parents[1]
ALLOWED = frozenset({"api.open-meteo.com", "api.frankfurter.dev", "dummyjson.com"})


@pytest.mark.parametrize(
    "malicious_url",
    [
        "http://api.open-meteo.com/v1/forecast",
        "https://169.254.169.254/latest/meta-data/",
        "https://127.0.0.1:8080/admin",
        "https://10.0.0.5/internal",
        "https://localhost/secret",
        "https://metadata.google.internal/computeMetadata/v1/",
        "https://user:pass@api.open-meteo.com/v1/forecast",
        "https://evil.attacker.example/exfil",
        "https://api.open-meteo.com/v1/forecast\r\nX-Injected: true",
        "https://[::ffff:127.0.0.1]/admin",
        "https://[::ffff:169.254.169.254]/latest/meta-data/",
        "https://0.0.0.0/internal",
        "https://metadata.goog/computeMetadata/v1/",
        "https://api.open-meteo.com:8080/v1/forecast",
    ],
)
def test_owasp_a10_ssrf_blocks_disallowed_or_internal_urls(malicious_url: str) -> None:
    """CWE-918: bloquea HTTP en claro, IPs metadata/privadas, credenciales en URL y hosts fuera de allowlist."""
    with pytest.raises(SecurityValidationError):
        validate_endpoint_url(malicious_url, ALLOWED)


def test_owasp_a10_blocks_http_redirects_to_prevent_ssrf_bypass() -> None:
    cfg = HTTPResilienceConfig(allowed_hosts=ALLOWED, min_interval_seconds=0.0, backoff_seconds=0.0)
    transport = httpx.MockTransport(
        lambda req: httpx.Response(302, headers={"Location": "http://169.254.169.254/latest"})
    )
    with ResilientHTTPClient(cfg, transport=transport) as client:
        with pytest.raises(SecurityValidationError, match="Redirección HTTP 302 bloqueada"):
            client.get_json("https://api.frankfurter.dev/v1/latest")
        with pytest.raises(SecurityValidationError, match="CWE-113"):
            client.get_json(
                "https://api.frankfurter.dev/v1/latest",
                headers={"X-Custom": "ok\r\nInjected: bad"},
            )


def test_owasp_a02_secrets_redacted_and_no_hardcoded_password(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """CWE-798 / CWE-532: sin contraseña default y redacción en repr() y headers."""
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    cfg = load_config(env_file=tmp_path / "missing.env")
    assert cfg.postgres.password == ""

    pg = PostgresConfig("localhost", 5432, "db", "user", "TopS3cret!", sslmode="require")
    creds = APICredentials(weather_api_key="KEY_A_123", fx_api_key="KEY_B_456")
    assert "TopS3cret!" not in repr(pg)
    assert "KEY_A_123" not in repr(creds)
    assert "KEY_B_456" not in repr(creds)

    safe_headers = redact_headers(
        {"Authorization": "Bearer secret-token", "X-API-Key": "k-123", "Accept": "application/json"}
    )
    assert safe_headers["Authorization"] == "***REDACTED***"
    assert safe_headers["X-API-Key"] == "***REDACTED***"
    assert safe_headers["Accept"] == "application/json"


def test_owasp_a04_enforces_max_response_bytes_and_max_pages() -> None:
    """CWE-400: protege contra payloads gigantes y paginación infinita."""
    small_cfg = HTTPResilienceConfig(
        allowed_hosts=ALLOWED,
        min_interval_seconds=0.0,
        backoff_seconds=0.0,
        max_response_bytes=50,
    )
    big_transport = httpx.MockTransport(lambda req: httpx.Response(200, content=b'{"x":"' + b"a" * 200 + b'"}'))
    with ResilientHTTPClient(small_cfg, transport=big_transport) as client:
        with pytest.raises(APIClientError, match="excede el límite"):
            client.get_json("https://api.frankfurter.dev/v1/latest")

    # Paginación acotada a max_pages=2 aunque la API reporte total=1000
    infinite_transport = httpx.MockTransport(
        lambda req: httpx.Response(
            200, json={"products": [{"id": 1, "title": "X", "price": 5.0}], "total": 1000}
        )
    )
    cfg_pages = HTTPResilienceConfig(allowed_hosts=ALLOWED, min_interval_seconds=0.0, max_pages=2)
    connector = CatalogAPIConnector("https://dummyjson.com/products", page_size=1, max_pages=2)
    with ResilientHTTPClient(cfg_pages, transport=infinite_transport) as client:
        res = connector.fetch_and_normalize(client=client)
    assert res.pages_fetched == 2


def test_owasp_a05_container_and_compose_hardening() -> None:
    """CWE-250: usuario no-root, loopback 127.0.0.1 y no-new-privileges."""
    containerfile = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in containerfile

    compose = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:" in compose
    assert "no-new-privileges:true" in compose
    assert "cap_drop:" in compose


def test_owasp_a10_blocks_dns_rebinding_to_private_or_metadata_ip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CWE-918: bloquea hosts permitidos que resuelvan por DNS a IPs internas/metadata."""
    import socket

    def _fake_getaddrinfo(host: str, port: int, type: int = 0) -> list[tuple]:
        return [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443))]

    monkeypatch.setattr(socket, "getaddrinfo", _fake_getaddrinfo)
    with pytest.raises(SecurityValidationError, match="resolvió a IP interna"):
        validate_endpoint_url("https://api.open-meteo.com/v1/forecast", ALLOWED, verify_dns=True)


def test_owasp_a10_fail_closed_when_allowed_hosts_empty_and_bq_validation() -> None:
    """CWE-918 / CWE-20: ALLOWED_API_HOSTS vacío debe fallar cerrado y BigQueryConfig valida IDs."""
    with pytest.raises(SecurityValidationError, match="fail-closed"):
        validate_endpoint_url("https://api.open-meteo.com/v1/forecast", frozenset())

    with pytest.raises(ValueError, match="GCP_PROJECT_ID inválido"):
        BigQueryConfig(enabled=True, project_id="BAD PROJECT!", dataset="ds", table="tbl")

    with pytest.raises(ValueError, match="BQ_TABLE inválido"):
        BigQueryConfig(enabled=True, project_id="valid-proj-1", dataset="ds", table="tbl; DROP")


@pytest.mark.parametrize(
    "private_ip",
    [
        "127.0.0.1",
        "10.0.0.5",
        "169.254.169.254",
        "192.168.1.10",
        "::ffff:127.0.0.1",
    ],
)
def test_owasp_a10_blocks_private_ip_even_when_in_allowlist(private_ip: str) -> None:
    """CWE-918: incluso si una IP privada figura en ALLOWED_API_HOSTS, debe bloquearse siempre."""
    url = f"https://[{private_ip}]/internal" if ":" in private_ip else f"https://{private_ip}/internal"
    permissive_allowlist = frozenset({private_ip})
    with pytest.raises(SecurityValidationError, match="interna/restringida bloqueada"):
        validate_endpoint_url(url, permissive_allowlist)
