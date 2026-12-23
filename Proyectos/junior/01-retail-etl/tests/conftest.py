"""Fixtures compartidas para la suite de pruebas."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest


@pytest.fixture
def sample_raw_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            {
                "transaction_id": "tx-001",
                "sale_date": "2025-01-10",
                "store_id": " str-01 ",
                "customer_id": "cust-01",
                "product_id": "prod-01",
                "product_name": "Auriculares Pro",
                "category": " electronica ",
                "quantity": "2",
                "unit_price": "100.00",
                "discount_pct": "10",
                "payment_method": "TARJETA_CREDITO",
                "source_file": "sales_a.csv",
            },
            # Duplicado con actualización de cantidad (debe prevalecer la última aparición)
            {
                "transaction_id": "TX-001",
                "sale_date": "2025-01-10",
                "store_id": "STR-01",
                "customer_id": "CUST-01",
                "product_id": "PROD-01",
                "product_name": "Auriculares Pro",
                "category": "Electronica",
                "quantity": "3",
                "unit_price": "100.00",
                "discount_pct": "0",
                "payment_method": "tarjeta_credito",
                "source_file": "sales_b.csv",
            },
            # Fecha inválida
            {
                "transaction_id": "TX-002",
                "sale_date": "2025-02-30",
                "store_id": "STR-01",
                "customer_id": "CUST-02",
                "product_id": "PROD-02",
                "product_name": "Mouse",
                "category": "Accesorios",
                "quantity": "1",
                "unit_price": "50.00",
                "discount_pct": "0",
                "payment_method": "efectivo",
                "source_file": "sales_a.csv",
            },
            # Cantidad negativa y precio cero
            {
                "transaction_id": "TX-003",
                "sale_date": "2025-01-12",
                "store_id": "STR-02",
                "customer_id": "CUST-03",
                "product_id": "PROD-03",
                "product_name": "Teclado",
                "category": "Electronica",
                "quantity": "-1",
                "unit_price": "0",
                "discount_pct": "150",
                "payment_method": "efectivo",
                "source_file": "sales_a.csv",
            },
            # Campo obligatorio faltante (customer_id)
            {
                "transaction_id": "TX-004",
                "sale_date": "2025-01-15",
                "store_id": "STR-02",
                "customer_id": "",
                "product_id": "PROD-04",
                "product_name": "Monitor",
                "category": "Electronica",
                "quantity": "1",
                "unit_price": "300.00",
                "discount_pct": "5",
                "payment_method": "transferencia",
                "source_file": "sales_a.csv",
            },
        ]
    )


@pytest.fixture
def project_raw_dir() -> Path:
    return Path(__file__).resolve().parents[1] / "data" / "raw"
