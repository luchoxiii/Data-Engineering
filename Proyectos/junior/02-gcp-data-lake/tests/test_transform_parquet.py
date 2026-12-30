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


def test_transform_preserves_previous_processed_data_on_write_failure(
    tmp_path: Path, project_source_dir: Path
) -> None:
    import pytest

    storage = LocalStorageBackend(tmp_path / "lake")
    ingest_to_raw(project_source_dir, storage, ingestion_date=date(2025, 2, 28))
    first = transform_raw_to_parquet(storage)
    assert len(first.parquet_keys) == 6
    initial_snapshot = {k: storage.download_bytes(k) for k in first.parquet_keys}

    # Simular fallo de escritura al subir el segundo archivo Parquet en la re-ejecución
    orig_upload = storage.upload_bytes
    calls = {"n": 0}

    def flaky_upload(key: str, data: bytes, content_type: str | None = None) -> str:
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("Simulated transient storage failure mid-write")
        return orig_upload(key, data, content_type=content_type)

    storage.upload_bytes = flaky_upload  # type: ignore[method-assign]
    with pytest.raises(OSError, match="Simulated transient storage failure"):
        transform_raw_to_parquet(storage)

    # Todas las particiones previas siguen presentes (nunca se borró antes de terminar de escribir)
    after_keys = set(storage.list_keys("processed/orders"))
    assert set(initial_snapshot.keys()).issubset(after_keys)
    # También verifica que precios < 0.005 que redondearían a 0.00 son enviados a cuarentena
    storage.upload_bytes = orig_upload  # type: ignore[method-assign]
    storage.delete_prefix("raw/orders")
    storage.upload_bytes(
        "raw/orders/ingestion_date=2025-03-02/subcent.csv",
        b"order_id,order_date,customer_id,product_id,product_name,category,channel,quantity,unit_price,currency\n"
        b"ORD-ZERO,2025-03-02,C-1,SKU-1,Tiny,home,web,1,0.004,USD\n",
    )
    res_sub = transform_raw_to_parquet(storage)
    assert res_sub.rows_valid == 0
    assert "invalid_unit_price" in res_sub.quarantine_df.iloc[0]["rejection_reason"]
    assert storage.list_keys("processed/orders") == []


def test_transform_parses_multiline_pretty_printed_json_objects(tmp_path: Path) -> None:
    import json

    storage = LocalStorageBackend(tmp_path / "lake")
    # 1) Un solo objeto JSON formateado en varias líneas (pretty-printed)
    single_pretty = json.dumps(
        {
            "order_id": "ORD-ML-1",
            "order_date": "2025-03-05",
            "customer_id": "C-10",
            "product_id": "SKU-10",
            "product_name": "Lamp",
            "category": "home",
            "channel": "web",
            "quantity": 2,
            "unit_price": 25.5,
            "currency": "USD",
        },
        indent=2,
    ).encode("utf-8")
    # 2) Múltiples objetos JSON pretty-printed concatenados en el mismo archivo
    multi_pretty = (
        json.dumps(
            {
                "order_id": "ORD-ML-2",
                "order_date": "2025-03-06",
                "customer_id": "C-11",
                "product_id": "SKU-11",
                "product_name": "Desk",
                "category": "home",
                "channel": "app",
                "quantity": 1,
                "unit_price": 199.99,
                "currency": "USD",
            },
            indent=2,
        )
        + "\n\n"
        + json.dumps(
            {
                "order_id": "ORD-ML-3",
                "order_date": "2025-03-07",
                "customer_id": "C-12",
                "product_id": "SKU-12",
                "product_name": "Chair",
                "category": "home",
                "channel": "web",
                "quantity": 3,
                "unit_price": 80.0,
                "currency": "USD",
            },
            indent=2,
        )
    ).encode("utf-8")

    storage.upload_bytes("raw/orders/ingestion_date=2025-03-07/single_pretty.json", single_pretty)
    storage.upload_bytes("raw/orders/ingestion_date=2025-03-07/multi_pretty.json", multi_pretty)

    result = transform_raw_to_parquet(storage)
    assert result.rows_read == 3
    assert result.rows_valid == 3
    assert result.rows_quarantined == 0
    assert len(result.parquet_keys) == 1


def test_transform_quarantines_int64_overflow_and_boolean_quantities(tmp_path: Path) -> None:
    import json

    storage = LocalStorageBackend(tmp_path / "lake")
    records = [
        {
            "order_id": "ORD-OVF-SCI",
            "order_date": "2025-03-08",
            "customer_id": "C-1",
            "product_id": "SKU-1",
            "product_name": "Overflow Sci",
            "category": "home",
            "channel": "web",
            "quantity": 1e20,
            "unit_price": 10.0,
            "currency": "USD",
        },
        {
            "order_id": "ORD-OVF-I64",
            "order_date": "2025-03-08",
            "customer_id": "C-1",
            "product_id": "SKU-2",
            "product_name": "Overflow Int64",
            "category": "home",
            "channel": "web",
            "quantity": 2**63,
            "unit_price": 10.0,
            "currency": "USD",
        },
        {
            "order_id": "ORD-BOOL",
            "order_date": "2025-03-08",
            "customer_id": "C-1",
            "product_id": "SKU-3",
            "product_name": "Bool Qty",
            "category": "home",
            "channel": "web",
            "quantity": True,
            "unit_price": 10.0,
            "currency": "USD",
        },
        {
            "order_id": "ORD-FRAC",
            "order_date": "2025-03-08",
            "customer_id": "C-1",
            "product_id": "SKU-4",
            "product_name": "Frac Qty",
            "category": "home",
            "channel": "web",
            "quantity": 2.5,
            "unit_price": 10.0,
            "currency": "USD",
        },
        {
            "order_id": "ORD-VALID",
            "order_date": "2025-03-08",
            "customer_id": "C-1",
            "product_id": "SKU-5",
            "product_name": "Valid Item",
            "category": "home",
            "channel": "web",
            "quantity": 3,
            "unit_price": 10.0,
            "currency": "USD",
        },
    ]
    storage.upload_bytes(
        "raw/orders/ingestion_date=2025-03-08/overflow.json",
        json.dumps(records).encode("utf-8"),
    )

    result = transform_raw_to_parquet(storage)
    assert result.rows_read == 5
    assert result.rows_valid == 1
    assert result.rows_quarantined == 4
    reasons = dict(
        zip(
            result.quarantine_df["order_id"],
            result.quarantine_df["rejection_reason"],
        )
    )
    assert "invalid_quantity" in reasons["ORD-OVF-SCI"]
    assert "invalid_quantity" in reasons["ORD-OVF-I64"]
    assert "invalid_quantity" in reasons["ORD-BOOL"]
    assert "invalid_quantity" in reasons["ORD-FRAC"]

    assert len(result.parquet_keys) == 1
    table = pq.read_table(io.BytesIO(storage.download_bytes(result.parquet_keys[0])))
    assert table.num_rows == 1
    assert table.column("order_id").to_pylist() == ["ORD-VALID"]
    assert table.column("quantity").to_pylist() == [3]
