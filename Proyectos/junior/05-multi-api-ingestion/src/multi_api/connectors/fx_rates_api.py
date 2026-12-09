"""Conector API B: Frankfurter FX (tipos de cambio por divisa)."""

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


class FXRatesAPIConnector:
    source_api = "frankfurter_fx"

    def __init__(
        self,
        endpoint: str,
        api_key: str = "",
        base_currency: str = "USD",
        symbols: tuple[str, ...] = ("EUR", "BRL", "GBP"),
    ) -> None:
        self.endpoint = endpoint
        self._api_key = api_key
        self.base_currency = base_currency.upper()
        self.symbols = symbols

    def fetch_and_normalize(
        self,
        client: ResilientHTTPClient | None = None,
        offline_fixture: Path | None = None,
    ) -> ConnectorExtractResult:
        if offline_fixture is not None:
            try:
                payload: dict[str, Any] = json.loads(offline_fixture.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValueError(
                    f"Fixture JSON malformado o demasiado profundo (CWE-674) en '{offline_fixture.name}': {type(exc).__name__}"
                ) from exc
        else:
            if client is None:
                raise ValueError("Se requiere `client` o `offline_fixture` para extraer datos.")
            headers = {"Authorization": f"Bearer {self._api_key}"} if self._api_key else None
            payload = client.get_json(
                self.endpoint,
                params={"base": self.base_currency, "symbols": ",".join(self.symbols)},
                headers=headers,
            )

        base = str(payload.get("base") or self.base_currency).upper()
        rate_date = str(payload.get("date") or datetime.now(timezone.utc).date().isoformat())
        event_ts = f"{rate_date}T00:00:00Z"
        extracted_at = datetime.now(timezone.utc).isoformat()
        rates = payload.get("rates") or {}

        records: list[UnifiedRecord] = []
        for currency, raw_rate in sorted(rates.items()):
            try:
                rate = float(raw_rate)
            except (TypeError, ValueError):
                logger.warning("Cotización FX inválida omitida (%s): %r", currency, raw_rate)
                continue
            if not math.isfinite(rate) or rate <= 0:
                logger.warning("Cotización FX no positiva/finita omitida (%s): %r", currency, raw_rate)
                continue
            pair = f"{base}_{str(currency).upper()}"
            records.append(
                UnifiedRecord(
                    record_id=f"{self.source_api}:{pair}:{rate_date}",
                    source_api=self.source_api,
                    endpoint=self.endpoint,
                    entity_type="fx_rate",
                    entity_key=pair,
                    metric_name="exchange_rate",
                    metric_value=rate,
                    unit=str(currency).upper(),
                    event_timestamp=event_ts,
                    extracted_at=extracted_at,
                    payload_json=json.dumps({"base": base, "quote": currency, "rate": rate, "date": rate_date}),
                )
            )

        return ConnectorExtractResult(
            source_api=self.source_api,
            endpoint=self.endpoint,
            records=records,
            pages_fetched=1,
        )
