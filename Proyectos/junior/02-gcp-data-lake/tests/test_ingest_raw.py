"""Pruebas unitarias para la ingesta de CSV y JSON a la zona raw/."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from gcp_data_lake.ingest_raw import IngestError, ingest_to_raw
from gcp_data_lake.storage import LocalStorageBackend


def test_ingest_csv_and_json_to_raw_zone(tmp_path: Path, project_source_dir: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    keys = ingest_to_raw(
        source_path=project_source_dir,
        storage=storage,
        raw_prefix="raw",
        ingestion_date=date(2025, 2, 28),
    )

    assert keys == [
        "raw/orders/ingestion_date=2025-02-28/orders_2025_01.csv",
        "raw/orders/ingestion_date=2025-02-28/orders_2025_02.json",
    ]
    assert storage.list_keys("raw/orders") == keys


def test_ingest_raises_on_empty_directory(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()

    with pytest.raises(IngestError, match="No se encontraron archivos CSV o JSON"):
        ingest_to_raw(empty_dir, storage)
