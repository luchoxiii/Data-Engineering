"""Pruebas unitarias para el módulo de extracción."""

from __future__ import annotations

from pathlib import Path

import pytest

from retail_etl.extract import (
    REQUIRED_COLUMNS,
    ExtractionError,
    extract_csv_files,
    normalize_column_name,
)


def test_normalize_column_name() -> None:
    assert normalize_column_name("  Transaction ID ") == "transaction_id"
    assert normalize_column_name("Discount-Pct (%)") == "discount_pct"
    assert normalize_column_name("Sale_Date") == "sale_date"


def test_extract_multiple_csv_files_from_directory(project_raw_dir: Path) -> None:
    df, files = extract_csv_files(project_raw_dir)
    assert len(files) == 2
    assert len(df) == 26
    for col in REQUIRED_COLUMNS:
        assert col in df.columns
    assert "source_file" in df.columns
    assert set(df["source_file"].unique()) == {"sales_2025_01.csv", "sales_2025_02.csv"}


def test_extract_fails_on_missing_required_columns(tmp_path: Path) -> None:
    bad_csv = tmp_path / "invalid.csv"
    bad_csv.write_text("transaction_id,sale_date\nTX-1,2025-01-01\n", encoding="utf-8")

    with pytest.raises(ExtractionError, match="columnas obligatorias"):
        extract_csv_files(bad_csv)


def test_extract_fails_on_empty_directory(tmp_path: Path) -> None:
    with pytest.raises(ExtractionError, match="No se encontraron archivos CSV"):
        extract_csv_files(tmp_path)


def test_extract_fails_on_duplicate_normalized_columns(tmp_path: Path) -> None:
    dup_csv = tmp_path / "dup_cols.csv"
    dup_csv.write_text(
        "Transaction ID,transaction_id,sale_date,store_id,customer_id,product_id,"
        "product_name,category,quantity,unit_price,discount_pct,payment_method\n"
        "TX-1,TX-1,2025-01-01,STR-1,C-1,P-1,Prod,Cat,1,10,0,efectivo\n",
        encoding="utf-8",
    )
    with pytest.raises(ExtractionError, match="columnas duplicadas"):
        extract_csv_files(dup_csv)


def test_extract_handles_utf8_bom_csv(tmp_path: Path) -> None:
    bom_csv = tmp_path / "bom.csv"
    bom_csv.write_text(
        "transaction_id,sale_date,store_id,customer_id,product_id,"
        "product_name,category,quantity,unit_price,discount_pct,payment_method\n"
        "TX-1,2025-01-01,STR-1,C-1,P-1,Prod,Cat,1,10,0,efectivo\n",
        encoding="utf-8-sig",
    )
    df, files = extract_csv_files(bom_csv)
    assert len(files) == 1
    assert len(df) == 1
    assert df.iloc[0]["transaction_id"] == "TX-1"


def test_extract_rejects_csv_with_extra_columns(tmp_path: Path) -> None:
    extra_col_csv = tmp_path / "extra_cols.csv"
    extra_col_csv.write_text(
        "transaction_id,sale_date,store_id,customer_id,product_id,"
        "product_name,category,quantity,unit_price,discount_pct,payment_method\n"
        "TX-1,2025-01-01,STR-1,C-1,P-1,Prod,Cat,1,10,0,efectivo,EXTRA_DATA\n",
        encoding="utf-8",
    )
    with pytest.raises(ExtractionError, match="columnas sobrantes"):
        extract_csv_files(extra_col_csv)
