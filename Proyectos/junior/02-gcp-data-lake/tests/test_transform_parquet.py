"""Pruebas unitarias para la transformación PyArrow a Parquet particionado."""

from __future__ import annotations

import io
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from gcp_data_lake.ingest_raw import ingest_to_raw
from gcp_data_lake.storage import LocalStorageBackend
from gcp_data_lake.transform_parquet import (
    PARQUET_SCHEMA,
    PARTITION_COLUMNS,
    transform_raw_to_parquet,
)


def test_transform_raw_csv_and_json_to_partitioned_parquet(
    tmp_path: Path, project_source_dir: Path
) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    ingest_to_raw(project_source_dir, storage, ingestion_date=date(2025, 2, 28))

    result = transform_raw_to_parquet(storage)

    # 9 filas CSV + 6 filas JSON = 15 leídas
    # Inválidas: ORD-0006 (fecha), ORD-0007 (customer_id), ORD-0008 (qty=-1), ORD-0013 (price=0) = 4
    # Duplicados: ORD-0004 (intra-CSV), ORD-0005 (CSV vs JSON) = 2
    # Válidas únicas: 9
    assert result.rows_read == 15
    assert result.rows_quarantined == 4
    assert result.duplicates_removed == 2
    assert result.rows_valid == 9
    assert len(result.parquet_keys) == 6  # 3 categorías x 2 meses (enero y febrero)

    total_rows_in_parquet = 0
    for key in result.parquet_keys:
        assert key.startswith("processed/orders/category=")
        assert "/order_year=2025/order_month=" in key
        assert key.endswith(".parquet")

        table = pq.read_table(io.BytesIO(storage.download_bytes(key)))
        assert table.schema.equals(PARQUET_SCHEMA)
        for part_col in PARTITION_COLUMNS:
            assert part_col not in table.schema.names
        total_rows_in_parquet += table.num_rows

    assert total_rows_in_parquet == 9

    reasons = dict(
        zip(
            result.quarantine_df["order_id"],
            result.quarantine_df["rejection_reason"],
        )
    )
    assert "invalid_order_date" in reasons["ORD-2025-0006"]
    assert "missing_customer_id" in reasons["ORD-2025-0007"]
    assert "invalid_quantity" in reasons["ORD-2025-0008"]
    assert "invalid_unit_price" in reasons["ORD-2025-0013"]


def test_transform_handles_empty_json_and_null_sentinels(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    storage.upload_bytes("raw/orders/ingestion_date=2025-03-01/empty.json", b"[]")
    storage.upload_bytes(
        "raw/orders/ingestion_date=2025-03-01/bad.json",
        (
            b'[{"order_id":"ORD-9","order_date":"2025-03-01","customer_id":null,'
            b'"product_id":"SKU-1","product_name":"n/a","category":"home",'
            b'"channel":"web","quantity":1,"unit_price":10.0,"currency":"USD"}]'
        ),
    )

    result = transform_raw_to_parquet(storage)
    assert result.rows_read == 1
    assert result.rows_valid == 0
    assert result.rows_quarantined == 1
    assert result.parquet_keys == []
    reason = result.quarantine_df.iloc[0]["rejection_reason"]
    assert "missing_customer_id" in reason
    assert "missing_product_name" in reason


def test_transform_rejects_infinity_unit_price(tmp_path: Path) -> None:
    storage = LocalStorageBackend(tmp_path / "lake")
    storage.upload_bytes(
        "raw/orders/ingestion_date=2025-03-01/inf.csv",
        b"order_id,order_date,customer_id,product_id,product_name,category,channel,quantity,unit_price,currency\n"
        b"ORD-INF,2025-03-01,C-1,SKU-1,Prod,home,web,1,inf,USD\n",
    )
    result = transform_raw_to_parquet(storage)
    assert result.rows_valid == 0
    assert "invalid_unit_price" in result.quarantine_df.iloc[0]["rejection_reason"]
