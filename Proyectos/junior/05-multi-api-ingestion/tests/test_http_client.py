"""Pruebas de resiliencia HTTP (429 Retry-After, 5xx backoff, 4xx fail-fast y paginación)."""

from __future__ import annotations

import httpx
import pytest

from multi_api.config import HTTPResilienceConfig
from multi_api.connectors.catalog_api import CatalogAPIConnector
from multi_api.http_client import APIClientError, ResilientHTTPClient


def _http_cfg(max_pages: int = 5) -> HTTPResilienceConfig:
    return HTTPResilienceConfig(
        allowed_hosts=frozenset({"dummyjson.com", "api.frankfurter.dev"}),
        timeout_seconds=5.0,
        max_retries=3,
        backoff_seconds=0.0,
        min_interval_seconds=0.0,
        max_pages=max_pages,
        max_response_bytes=1024 * 1024,
    )


def test_http_client_retries_on_429_and_503_then_succeeds() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        if calls["n"] == 2:
            return httpx.Response(503)
        return httpx.Response(200, json={"ok": True})

    with ResilientHTTPClient(_http_cfg(), transport=httpx.MockTransport(handler)) as client:
        data = client.get_json("https://api.frankfurter.dev/v1/latest")

    assert data == {"ok": True}
    assert calls["n"] == 3


def test_http_client_fails_fast_on_404() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(404)

    with ResilientHTTPClient(_http_cfg(), transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(APIClientError, match="no recuperable 404"):
            client.get_json("https://api.frankfurter.dev/v1/missing")

    assert calls["n"] == 1


def test_catalog_connector_paginates_across_multiple_pages() -> None:
    pages_served = []

    def handler(request: httpx.Request) -> httpx.Response:
        skip = int(request.url.params.get("skip", "0"))
        pages_served.append(skip)
        if skip == 0:
            return httpx.Response(
                200,
                json={
                    "products": [
                        {"id": 1, "title": "A", "price": 10.0},
                        {"id": 2, "title": "B", "price": 20.0},
                    ],
                    "total": 3,
                    "skip": 0,
                    "limit": 2,
                },
            )
        return httpx.Response(
            200,
            json={
                "products": [{"id": 3, "title": "C", "price": 30.0}],
                "total": 3,
                "skip": 2,
                "limit": 2,
            },
        )

    connector = CatalogAPIConnector("https://dummyjson.com/products", page_size=2, max_pages=5)
    with ResilientHTTPClient(_http_cfg(), transport=httpx.MockTransport(handler)) as client:
        result = connector.fetch_and_normalize(client=client)

    assert pages_served == [0, 2]
    assert result.pages_fetched == 2
    assert len(result.records) == 3


def test_dns_timeout_and_postgres_anti_hang_options(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket
    import time

    from multi_api.config import PostgresConfig
    from multi_api.http_client import APIClientError, resolve_and_validate_dns

    # DNS lento debe abortar por timeout en vez de colgar el hilo indefinidamente
    def slow_dns(*_args, **_kwargs):
        time.sleep(0.5)
        return []

    monkeypatch.setattr(socket, "getaddrinfo", slow_dns)
    with pytest.raises(APIClientError, match="Timeout resolviendo DNS"):
        resolve_and_validate_dns("example.com", timeout_seconds=0.05)

    # PostgreSQL DSN incluye lock_timeout/statement_timeout y soporte /cloudsql/
    pg = PostgresConfig("localhost", 5434, "multi_api_db", "api_user", "pw")
    assert "lock_timeout=10000" in pg.dsn
    assert "statement_timeout=60000" in pg.dsn
    pg_unix = PostgresConfig("/cloudsql/p:r:i", 5432, "multi_api_db", "api_user", "pw", sslmode="require")
    assert "sslmode=disable" in pg_unix.dsn
