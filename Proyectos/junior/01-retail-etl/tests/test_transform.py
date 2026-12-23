"""Pruebas unitarias para limpieza, normalización, validación y cuarentena."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd

from retail_etl.transform import save_quarantine, transform_sales


def test_transform_cleans_deduplicates_and_quarantines(sample_raw_df: pd.DataFrame) -> None:
    result = transform_sales(sample_raw_df)

    assert result.rows_read == 5
    assert result.duplicates_removed == 1
    assert len(result.valid_df) == 1
    assert len(result.quarantine_df) == 3

    valid_row = result.valid_df.iloc[0]
    assert valid_row["transaction_id"] == "TX-001"
    assert valid_row["sale_date"] == date(2025, 1, 10)
    assert valid_row["store_id"] == "STR-01"
    assert valid_row["category"] == "Electronica"
    assert valid_row["payment_method"] == "tarjeta_credito"
    assert valid_row["quantity"] == 3
    assert valid_row["discount_pct"] == 0.0
    assert valid_row["total_amount"] == 300.0
    assert valid_row["source_file"] == "sales_b.csv"

    reasons = dict(
        zip(
            result.quarantine_df["transaction_id"],
            result.quarantine_df["rejection_reason"],
        )
    )
    assert "invalid_sale_date" in reasons["TX-002"]
    assert "invalid_quantity" in reasons["TX-003"]
    assert "invalid_unit_price" in reasons["TX-003"]
    assert "invalid_discount_pct" in reasons["TX-003"]
    assert "missing_customer_id" in reasons["TX-004"]


def test_transform_handles_empty_dataframe() -> None:
    empty_df = pd.DataFrame(columns=["transaction_id", "sale_date"])
    result = transform_sales(empty_df)
    assert result.rows_read == 0
    assert result.valid_df.empty
    assert result.quarantine_df.empty
    assert result.duplicates_removed == 0


def test_save_quarantine_writes_csv(tmp_path: Path, sample_raw_df: pd.DataFrame) -> None:
    result = transform_sales(sample_raw_df)
    output_file = save_quarantine(result.quarantine_df, tmp_path, run_id="test-run")

    assert output_file is not None
    assert output_file.exists()
    saved = pd.read_csv(output_file)
    assert len(saved) == 3
    assert "rejection_reason" in saved.columns


def test_transform_rejects_case_insensitive_null_sentinels() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-100",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "null",
                "product_id": "PROD-01",
                "product_name": "N/A",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "50.0",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            }
        ]
    )
    result = transform_sales(df)
    assert result.valid_df.empty
    assert len(result.quarantine_df) == 1
    reason = result.quarantine_df.iloc[0]["rejection_reason"]
    assert "missing_customer_id" in reason
    assert "missing_product_name" in reason


def test_transform_rejects_infinity_numeric_values() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-INF",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "inf",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            }
        ]
    )
    result = transform_sales(df)
    assert result.valid_df.empty
    assert "invalid_unit_price" in result.quarantine_df.iloc[0]["rejection_reason"]


def test_transform_quarantines_postgres_int32_and_numeric_overflow() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-OVF-1",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": "9999999999",
                "unit_price": "10.0",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            },
            {
                "transaction_id": "TX-OVF-2",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Producto",
                "category": "Electronica",
                "quantity": "1000000",
                "unit_price": "9000000000.00",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            },
        ]
    )
    result = transform_sales(df)
    assert result.valid_df.empty
    assert len(result.quarantine_df) == 2
    assert "invalid_quantity" in result.quarantine_df.iloc[0]["rejection_reason"]
    assert "total_amount_overflow" in result.quarantine_df.iloc[1]["rejection_reason"]


def test_transform_rejects_subcent_price_that_rounds_to_zero() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-SUBCENT",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Micro Item",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "0.004",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            },
            {
                "transaction_id": "TX-CENT-OK",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-02",
                "product_name": "Valid Cent Item",
                "category": "Electronica",
                "quantity": "2",
                "unit_price": "0.01",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            },
        ]
    )
    result = transform_sales(df)
    assert len(result.valid_df) == 1
    assert result.valid_df.iloc[0]["transaction_id"] == "TX-CENT-OK"
    assert float(result.valid_df.iloc[0]["unit_price"]) == 0.01
    assert len(result.quarantine_df) == 1
    assert result.quarantine_df.iloc[0]["transaction_id"] == "TX-SUBCENT"
    assert "invalid_unit_price" in result.quarantine_df.iloc[0]["rejection_reason"]


def test_transform_quarantines_missing_discount_pct() -> None:
    df = pd.DataFrame(
        [
            {
                "transaction_id": "TX-NODISC-1",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Monitor",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "349.00",
                "discount_pct": "",
                "payment_method": "transferencia",
                "source_file": "a.csv",
            },
            {
                "transaction_id": "TX-NODISC-2",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-02",
                "product_name": "Mouse",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "50.00",
                "discount_pct": "null",
                "payment_method": "efectivo",
                "source_file": "a.csv",
            },
        ]
    )
    result = transform_sales(df)
    assert result.valid_df.empty
    assert len(result.quarantine_df) == 2
    assert all("missing_discount_pct" in r for r in result.quarantine_df["rejection_reason"])


def test_get_logger_preserves_configured_log_level(monkeypatch) -> None:
    import logging
    from retail_etl.logger import ROOT_LOGGER_NAME, configure_logging, get_logger

    root = logging.getLogger(ROOT_LOGGER_NAME)
    orig_level = root.level
    try:
        configure_logging("DEBUG")
        assert root.level == logging.DEBUG
        sub = get_logger("retail_etl.test_sub")
        assert root.level == logging.DEBUG
        assert sub.getEffectiveLevel() == logging.DEBUG

        configure_logging("WARNING")
        sub2 = get_logger("retail_etl.test_sub2")
        assert root.level == logging.WARNING
        assert sub2.getEffectiveLevel() == logging.WARNING

        # Si el root aún no tiene handlers, get_logger respeta LOG_LEVEL del entorno
        saved_handlers = list(root.handlers)
        root.handlers.clear()
        monkeypatch.setenv("LOG_LEVEL", "ERROR")
        try:
            sub3 = get_logger("retail_etl.test_sub3")
            assert root.level == logging.ERROR
            assert sub3.getEffectiveLevel() == logging.ERROR
        finally:
            root.handlers[:] = saved_handlers
    finally:
        root.setLevel(orig_level)
