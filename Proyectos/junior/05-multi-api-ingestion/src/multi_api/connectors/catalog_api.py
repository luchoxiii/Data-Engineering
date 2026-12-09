"""Conector API C: DummyJSON Products (endpoint paginado con límite max_pages anti-DoS)."""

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


class CatalogAPIConnector:
    source_api = "dummyjson_catalog"

    def __init__(
        self,
        endpoint: str,
        api_key: str = "",
        page_size: int = 2,
        max_pages: int = 5,
    ) -> None:
        self.endpoint = endpoint
        self._api_key = api_key
        self.page_size = page_size
        self.max_pages = max_pages

    def fetch_and_normalize(
        self,
        client: ResilientHTTPClient | None = None,
        offline_fixture: Path | None = None,
    ) -> ConnectorExtractResult:
        pages: list[dict[str, Any]] = []

        if offline_fixture is not None:
            try:
                fixture_data = json.loads(offline_fixture.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValueError(
                    f"Fixture JSON malformado o demasiado profundo (CWE-674) en '{offline_fixture.name}': {type(exc).__name__}"
                ) from exc
            pages = list(fixture_data.get("pages", []))[: self.max_pages]
        else:
            if client is None:
                raise ValueError("Se requiere `client` o `offline_fixture` para extraer datos.")
            headers = {"Authorization": f"Bearer {self._api_key}"} if self._api_key else None
            skip = 0
            for _ in range(self.max_pages):
                page = client.get_json(
                    self.endpoint,
                    params={"limit": self.page_size, "skip": skip},
                    headers=headers,
                )
                pages.append(page)
                products = page.get("products") or []
                total = int(page.get("total", len(products)))
                skip += len(products)
                if not products or skip >= total:
                    break

        now_iso = datetime.now(timezone.utc).isoformat()
        day_key = now_iso[:10]
        records: list[UnifiedRecord] = []

        for page in pages:
            for prod in page.get("products") or []:
                if not isinstance(prod, dict) or prod.get("id") is None or prod.get("price") is None:
                    logger.warning("Producto omitido por campos obligatorios faltantes en %s.", self.source_api)
                    continue
                try:
                    price = float(prod["price"])
                except (TypeError, ValueError):
                    logger.warning("Producto omitido por precio no numérico en %s (id=%s).", self.source_api, prod.get("id"))
                    continue
                if not math.isfinite(price) or price < 0:
                    logger.warning("Producto omitido por precio negativo o no finito en %s (id=%s).", self.source_api, prod.get("id"))
                    continue
                prod_id = str(prod["id"])
                records.append(
                    UnifiedRecord(
                        record_id=f"{self.source_api}:product_{prod_id}:price:{day_key}",
                        source_api=self.source_api,
                        endpoint=self.endpoint,
                        entity_type="catalog_product",
                        entity_key=f"PROD-{prod_id}",
                        metric_name="unit_price",
                        metric_value=price,
                        unit="USD",
                        event_timestamp=now_iso,
                        extracted_at=now_iso,
                        payload_json=json.dumps(
                            {
                                "id": prod["id"],
                                "title": prod.get("title", ""),
                                "category": prod.get("category", ""),
                                "stock": prod.get("stock", 0),
                            }
                        ),
                    )
                )

        return ConnectorExtractResult(
            source_api=self.source_api,
            endpoint=self.endpoint,
            records=records,
            pages_fetched=len(pages),
        )
