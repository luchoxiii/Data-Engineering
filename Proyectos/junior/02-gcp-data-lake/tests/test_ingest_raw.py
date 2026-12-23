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

    assert len(keys) == 2
    assert keys[0].startswith("raw/orders/ingestion_date=2025-02-28/orders_2025_01_")
    assert keys[0].endswith(".csv")
    assert keys[1].startswith("raw/orders/ingestion_date=2025-02-28/orders_2025_02_")
    assert keys[1].endswith(".json")
    assert sorted(storage.list_keys("raw/orders")) == sorted(keys)


def test_ingest_preserves_distinct_files_with_same_name_and_date(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    batch_a = tmp_path / "batch_a"
    batch_b = tmp_path / "batch_b"
    batch_a.mkdir()
    batch_b.mkdir()

    file_a = batch_a / "orders.csv"
    file_b = batch_b / "orders.csv"
    file_a.write_text("order_id,quantity\nORD-1,1\n", encoding="utf-8")
    file_b.write_text("order_id,quantity\nORD-2,5\n", encoding="utf-8")

    keys_a = ingest_to_raw(file_a, storage, ingestion_date=date(2025, 3, 1))
    keys_b = ingest_to_raw(file_b, storage, ingestion_date=date(2025, 3, 1))
    keys_a_retry = ingest_to_raw(file_a, storage, ingestion_date=date(2025, 3, 1))

    # Dos archivos distintos con mismo nombre y fecha no se sobrescriben
    assert keys_a != keys_b
    assert len(storage.list_keys("raw/orders/ingestion_date=2025-03-01")) == 2
    # Reingestar exactamente el mismo contenido es idempotente
    assert keys_a_retry == keys_a
    assert b"ORD-1" in storage.download_bytes(keys_a[0])
    assert b"ORD-2" in storage.download_bytes(keys_b[0])


def test_ingest_raises_on_empty_directory(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    empty_dir = tmp_path / "empty"
    empty_dir.mkdir()

    with pytest.raises(IngestError, match="No se encontraron archivos CSV o JSON"):
        ingest_to_raw(empty_dir, storage)
