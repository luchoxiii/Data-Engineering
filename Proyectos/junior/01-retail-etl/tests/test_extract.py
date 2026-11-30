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
