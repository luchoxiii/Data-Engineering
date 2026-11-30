"""Pruebas unitarias para el módulo de carga (con mocks de psycopg)."""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

import pandas as pd
import pytest

from retail_etl.config import DatabaseConfig
from retail_etl.load import (
    LoadError,
    UPSERT_SALES_SQL,
    connect_with_retries,
    ensure_schema,
    upsert_sales,
)


def test_upsert_sales_batches_and_commits() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": f"TX-{i}",
                "sale_date": date(2025, 1, 10),
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": 1,
                "unit_price": 100.0,
                "discount_pct": 0.0,
                "total_amount": 100.0,
                "payment_method": "efectivo",
                "source_file": "sales.csv",
            }
            for i in range(5)
        ]
    )

    mock_cursor = MagicMock()
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    loaded = upsert_sales(mock_conn, df, batch_size=2)

    assert loaded == 5
    assert mock_cursor.executemany.call_count == 3
    assert mock_cursor.executemany.call_args_list[0].args[0] == UPSERT_SALES_SQL
    mock_conn.commit.assert_called_once()


def test_upsert_sales_rolls_back_on_error() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-1",
                "sale_date": date(2025, 1, 10),
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": 1,
                "unit_price": 100.0,
                "discount_pct": 0.0,
                "total_amount": 100.0,
                "payment_method": "efectivo",
                "source_file": "sales.csv",
            }
        ]
    )

    mock_cursor = MagicMock()
    mock_cursor.executemany.side_effect = RuntimeError("DB failure")
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with pytest.raises(LoadError, match="Error durante la carga"):
        upsert_sales(mock_conn, df)

    mock_conn.rollback.assert_called_once()


def test_connect_with_retries_raises_after_exhausting_attempts() -> None:
    db_cfg = DatabaseConfig(
        host="localhost",
        port=5432,
        dbname="retail_db",
        user="retail_user",
        password="pwd",
        max_retries=2,
        retry_delay_seconds=0.0,
    )

    with patch("retail_etl.load.psycopg.connect", side_effect=OSError("connection refused")) as mock_connect:
        with pytest.raises(LoadError, match="tras 2 intentos"):
            connect_with_retries(db_cfg)
        assert mock_connect.call_count == 2


def test_ensure_schema_rolls_back_on_sql_error(tmp_path) -> None:
    bad_sql = tmp_path / "bad.sql"
    bad_sql.write_text("INVALID SQL;", encoding="utf-8")

    mock_cursor = MagicMock()
    mock_cursor.execute.side_effect = RuntimeError("syntax error")
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor

    with pytest.raises(LoadError, match="Error aplicando esquema"):
        ensure_schema(mock_conn, bad_sql)

    mock_conn.rollback.assert_called_once()
