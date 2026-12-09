"""Pruebas de integración, idempotencia, aislamiento de fallos y exportación BigQuery."""

from __future__ import annotations

import sqlite3
from pathlib import Path
from unittest.mock import MagicMock

from multi_api.config import (
    APICredentials,
    BigQueryConfig,
    HTTPResilienceConfig,
    IngestionConfig,
    PostgresConfig,
)
from multi_api.connectors.catalog_api import CatalogAPIConnector
from multi_api.connectors.weather_api import WeatherAPIConnector
from multi_api.http_client import APIClientError
from multi_api.pipeline import run_multi_api_ingestion
from multi_api.storage import UnifiedMetricsRepository, export_records_to_bigquery

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_config(tmp_path: Path) -> IngestionConfig:
    return IngestionConfig(
        storage_backend="sqlite",
        postgres=PostgresConfig("localhost", 5432, "multi_api_db", "api_user", ""),
        bigquery=BigQueryConfig(enabled=False),
        credentials=APICredentials(),
        http=HTTPResilienceConfig(
            allowed_hosts=frozenset({"api.open-meteo.com", "api.frankfurter.dev", "dummyjson.com"}),
            min_interval_seconds=0.0,
            backoff_seconds=0.0,
        ),
        weather_url="https://api.open-meteo.com/v1/forecast",
        fx_url="https://api.frankfurter.dev/v1/latest",
        catalog_url="https://dummyjson.com/products",
        sqlite_db_path=tmp_path / "multi_api.db",
        sample_responses_dir=PROJECT_ROOT / "data" / "sample_responses",
        quarantine_dir=tmp_path / "quarantine",
        sql_dir=PROJECT_ROOT / "sql",
    )


def test_offline_three_api_ingestion_is_idempotent(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)

    run1 = run_multi_api_ingestion(cfg, offline_mode=True)
    run2 = run_multi_api_ingestion(cfg, offline_mode=True)

    # 2 weather + 3 FX + 4 catalog (2 páginas) = 9 registros unificados
    assert run1.sources_succeeded == 3
    assert run1.sources_failed == 0
    assert run1.total_records_loaded == 9
    assert run2.total_records_loaded == 9

    repo = UnifiedMetricsRepository(cfg)
    counts = repo.count_by_source()
    assert counts == {
        "dummyjson_catalog": 4,
        "frankfurter_fx": 3,
        "open_meteo_weather": 2,
    }


def test_fault_isolation_allows_other_apis_to_succeed(tmp_path: Path) -> None:
    """Criterio de aceptación: el fallo aislado de una API no bloquea las demás fuentes."""
    cfg = _make_config(tmp_path)
    samples = cfg.sample_responses_dir

    class FailingFXConnector:
        source_api = "frankfurter_fx"
        endpoint = "https://api.frankfurter.app/latest"

        def fetch_and_normalize(self, client=None, offline_fixture=None):
            raise APIClientError("HTTP 503 Service Unavailable")

    connectors = [
        (WeatherAPIConnector(cfg.weather_url), samples / "weather_open_meteo.json"),
        (FailingFXConnector(), samples / "fx_frankfurter.json"),
        (CatalogAPIConnector(cfg.catalog_url, max_pages=5), samples / "catalog_dummyjson.json"),
    ]

    summary = run_multi_api_ingestion(cfg, offline_mode=True, connectors=connectors)

    assert summary.sources_succeeded == 2
    assert summary.sources_failed == 1
    assert summary.total_records_loaded == 6

    with sqlite3.connect(cfg.sqlite_db_path) as conn:
        rows = dict(
            conn.execute(
                "SELECT source_api, status FROM ingestion_runs WHERE run_id = ?",
                (summary.run_id,),
            ).fetchall()
        )
    assert rows == {
        "open_meteo_weather": "SUCCESS",
        "frankfurter_fx": "FAILED",
        "dummyjson_catalog": "SUCCESS",
    }


def test_export_records_to_bigquery_with_mock_client(tmp_path: Path) -> None:
    cfg = _make_config(tmp_path)
    weather = WeatherAPIConnector(cfg.weather_url).fetch_and_normalize(
        offline_fixture=cfg.sample_responses_dir / "weather_open_meteo.json"
    )
    mock_bq = MagicMock()
    mock_bq.insert_rows_json.return_value = []

    bq_cfg = BigQueryConfig(enabled=True, project_id="demo-proj", dataset="ds", table="tbl")
    exported = export_records_to_bigquery(weather.records, bq_cfg, client=mock_bq)

    assert exported == 2
    mock_bq.insert_rows_json.assert_called_once()


def test_fx_connector_skips_invalid_rates_and_cli_handles_config_errors(tmp_path: Path) -> None:
    from multi_api.connectors.fx_rates_api import FXRatesAPIConnector
    from multi_api.pipeline import main

    bad_fx = tmp_path / "bad_fx.json"
    bad_fx.write_text(
        '{"base": "USD", "date": "2025-02-28", "rates": {"EUR": 0.95, "BAD1": null, "BAD2": -1, "BAD3": "inf"}}',
        encoding="utf-8",
    )
    res = FXRatesAPIConnector("https://api.frankfurter.app/latest").fetch_and_normalize(offline_fixture=bad_fx)
    assert len(res.records) == 1
    assert res.records[0].entity_key == "USD_EUR"

    # CLI con --backend postgres sin POSTGRES_PASSWORD retorna exit code 1 sin traceback crudo
    assert main(["--offline-demo", "--backend", "postgres"]) == 1
