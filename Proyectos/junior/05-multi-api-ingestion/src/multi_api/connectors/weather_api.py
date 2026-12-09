"""Conector API A: Open-Meteo (datos meteorológicos operativos por ciudad)."""

from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from multi_api.http_client import ResilientHTTPClient
from multi_api.logger import get_logger
from multi_api.models import ConnectorExtractResult, UnifiedRecord

logger = get_logger(__name__)


class WeatherAPIConnector:
    source_api = "open_meteo_weather"

    def __init__(
        self,
        endpoint: str,
        api_key: str = "",
        city_key: str = "buenos_aires",
        latitude: float = -34.6037,
        longitude: float = -58.3816,
    ) -> None:
        self.endpoint = endpoint
        self._api_key = api_key
        self.city_key = city_key
        self.latitude = latitude
        self.longitude = longitude

    def fetch_and_normalize(
        self,
        client: ResilientHTTPClient | None = None,
        offline_fixture: Path | None = None,
    ) -> ConnectorExtractResult:
        if offline_fixture is not None:
            try:
                payload: dict[str, Any] = json.loads(offline_fixture.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValueError(f"Fixture JSON inválido o demasiado profundo (CWE-674): {type(exc).__name__}") from exc
        else:
            if client is None:
                raise ValueError("Se requiere `client` o `offline_fixture` para extraer datos.")
            headers = {"X-API-Key": self._api_key} if self._api_key else None
            payload = client.get_json(
                self.endpoint,
                params={
                    "latitude": self.latitude,
                    "longitude": self.longitude,
                    "current": "temperature_2m,wind_speed_10m",
                    "timezone": "UTC",
                },
                headers=headers,
            )

        current = payload.get("current") or {}
        event_ts = str(current.get("time") or datetime.now(timezone.utc).isoformat())
        if not event_ts.endswith("Z") and "+" not in event_ts:
            event_ts = f"{event_ts}Z"
        extracted_at = datetime.now(timezone.utc).isoformat()

        records: list[UnifiedRecord] = []
        metric_specs = (
            ("temperature_2m", "celsius"),
            ("wind_speed_10m", "km_h"),
        )
        for metric_name, unit in metric_specs:
            if metric_name in current and current[metric_name] is not None:
                try:
                    val = float(current[metric_name])
                except (TypeError, ValueError):
                    logger.warning("Métrica no numérica omitida en %s: %s", self.source_api, metric_name)
                    continue
                if not math.isfinite(val):
                    logger.warning("Métrica no finita omitida en %s: %s", self.source_api, metric_name)
                    continue
                records.append(
                    UnifiedRecord(
                        record_id=f"{self.source_api}:{self.city_key}:{metric_name}:{event_ts}",
                        source_api=self.source_api,
                        endpoint=self.endpoint,
                        entity_type="city_weather",
                        entity_key=self.city_key,
                        metric_name=metric_name,
                        metric_value=val,
                        unit=unit,
                        event_timestamp=event_ts,
                        extracted_at=extracted_at,
                        payload_json=json.dumps({"city": self.city_key, metric_name: val}),
                    )
                )

        return ConnectorExtractResult(
            source_api=self.source_api,
            endpoint=self.endpoint,
            records=records,
            pages_fetched=1,
        )
