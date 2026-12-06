"""Generador reproducible multi-formato (CSV + JSONL + Parquet) con data skew controlado."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .logger import get_logger

logger = get_logger(__name__)

REGIONS = ("LATAM_SOUTH", "LATAM_NORTH", "NORTH_AMERICA", "EUROPE")
CHANNELS = ("web", "mobile", "marketplace", "store")
CATEGORIES = ("electronics", "home_office", "sports", "apparel", "accessories")


@dataclass(frozen=True)
class GeneratedDatasetPaths:
    orders_csv: Path
    web_events_jsonl: Path
    products_parquet: Path
    stores_parquet: Path
    total_orders_rows: int
    total_web_events_rows: int
    input_total_bytes: int


def generate_multi_format_dataset(
    output_dir: Path,
    num_orders: int = 12_000,
    seed: int = 42,
    skew_hot_ratio: float = 0.45,
) -> GeneratedDatasetPaths:
    """Genera un dataset reproducible multi-formato (CSV, JSONL y Parquet) con claves calientes (skew)."""
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # 1. Dimensión de productos (Parquet)
    n_products = 40
    prod_ids = [f"PROD-{i:04d}" for i in range(1, n_products + 1)]
    prod_cats = [CATEGORIES[i % len(CATEGORIES)] for i in range(n_products)]
    unit_costs = np.round(rng.uniform(15.0, 420.0, size=n_products), 2)
    list_prices = np.round(unit_costs * rng.uniform(1.30, 2.10, size=n_products), 2)
    products_df = pd.DataFrame(
        {
            "product_id": prod_ids,
            "product_name": [f"Item {cat.title()} {idx:02d}" for idx, cat in enumerate(prod_cats, 1)],
            "category": prod_cats,
            "unit_cost": unit_costs,
            "list_price": list_prices,
        }
    )
    products_parquet = output_dir / "products.parquet"
    pq.write_table(
        pa.Table.from_pandas(products_df, preserve_index=False),
        products_parquet,
        compression="snappy",
    )

    # 2. Dimensión de tiendas / regiones (Parquet)
    n_stores = 16
    store_ids = [f"STR-{i:03d}" for i in range(1, n_stores + 1)]
    stores_df = pd.DataFrame(
        {
            "store_id": store_ids,
            "store_name": [f"Hub Store {i:03d}" for i in range(1, n_stores + 1)],
            "region": [REGIONS[i % len(REGIONS)] for i in range(n_stores)],
            "tier": ["flagship" if i % 4 == 0 else "standard" for i in range(n_stores)],
        }
    )
    stores_parquet = output_dir / "stores.parquet"
    pq.write_table(
        pa.Table.from_pandas(stores_df, preserve_index=False),
        stores_parquet,
        compression="snappy",
    )

    # 3. Pedidos con data skew controlado (CSV)
    # Una fracción `skew_hot_ratio` se concentra en 1 clave caliente ("CUST-HOT-0001") para simular skew real
    n_hot = int(num_orders * skew_hot_ratio)
    n_regular = num_orders - n_hot
    regular_pool = np.array([f"CUST-{i:05d}" for i in range(1, 1501)])
    hot_customers = np.full(n_hot, "CUST-HOT-0001", dtype=object)
    regular_customers = rng.choice(regular_pool, size=n_regular, replace=True)
    customer_ids = np.concatenate([hot_customers, regular_customers])
    rng.shuffle(customer_ids)

    base_date = date(2025, 1, 1)
    day_offsets = rng.integers(0, 90, size=num_orders)
    order_dates = [(base_date + timedelta(days=int(d))).isoformat() for d in day_offsets]

    chosen_prod_idx = rng.integers(0, n_products, size=num_orders)
    chosen_store_idx = rng.integers(0, n_stores, size=num_orders)
    quantities = rng.integers(1, 6, size=num_orders)
    discounts = rng.choice([0.0, 5.0, 10.0, 15.0], size=num_orders, p=[0.55, 0.20, 0.15, 0.10])
    channels = rng.choice(CHANNELS, size=num_orders, p=[0.42, 0.30, 0.18, 0.10])
    statuses = rng.choice(["completed", "cancelled"], size=num_orders, p=[0.92, 0.08])

    orders_df = pd.DataFrame(
        {
            "order_id": [f"SPK-2025-{i:07d}" for i in range(1, num_orders + 1)],
            "order_date": order_dates,
            "customer_id": customer_ids,
            "product_id": [prod_ids[i] for i in chosen_prod_idx],
            "store_id": [store_ids[i] for i in chosen_store_idx],
            "channel": channels,
            "status": statuses,
            "quantity": quantities.astype(str),
            "unit_price": [f"{list_prices[i]:.2f}" for i in chosen_prod_idx],
            "discount_pct": [f"{d:.1f}" for d in discounts],
            "extra_notes": [f"note_{i % 50}" for i in range(num_orders)],
        }
    )

    # Inyectar 3 filas inválidas + 1 duplicado determinístico para validar calidad, dedup y CWE-1236
    dirty_rows = pd.DataFrame(
        [
            {
                "order_id": "SPK-BAD-0001",
                "order_date": "2025-01-15",
                "customer_id": "CUST-00001",
                "product_id": "PROD-0001",
                "store_id": "STR-001",
                "channel": "web",
                "status": "completed",
                "quantity": "-5",
                "unit_price": "100.00",
                "discount_pct": "0.0",
                "extra_notes": "=CMD|' /C calc'!A0",
            },
            {
                "order_id": "SPK-BAD-0002",
                "order_date": "invalid-date",
                "customer_id": "CUST-00002",
                "product_id": "PROD-0002",
                "store_id": "STR-002",
                "channel": "mobile",
                "status": "completed",
                "quantity": "2",
                "unit_price": "50.00",
                "discount_pct": "120.0",
                "extra_notes": "bad_discount_and_date",
            },
            orders_df.iloc[0].to_dict(),  # Duplicado exacto de SPK-2025-0000001
        ]
    )
    orders_full = pd.concat([orders_df, dirty_rows], ignore_index=True)
    orders_csv = output_dir / "orders.csv"
    orders_full.to_csv(orders_csv, index=False)

    # 4. Eventos de navegación / sesiones web (JSON Lines) vinculados a una muestra de order_id
    sample_n = max(100, num_orders // 2)
    sample_order_ids = orders_df["order_id"].iloc[:sample_n].tolist()
    event_types = rng.choice(["page_view", "add_to_cart", "checkout"], size=sample_n, p=[0.5, 0.3, 0.2])
    latencies = np.round(rng.uniform(40.0, 950.0, size=sample_n), 1)
    web_events_jsonl = output_dir / "web_events.jsonl"
    with web_events_jsonl.open("w", encoding="utf-8") as fh:
        for oid, etype, lat in zip(sample_order_ids, event_types, latencies):
            fh.write(
                json.dumps(
                    {
                        "order_id": oid,
                        "event_type": str(etype),
                        "latency_ms": float(lat),
                        "device": "mobile" if lat > 500 else "desktop",
                    }
                )
                + "\n"
            )

    total_bytes = sum(
        p.stat().st_size for p in (orders_csv, web_events_jsonl, products_parquet, stores_parquet)
    )
    logger.info(
        "Dataset multi-formato generado | orders_csv=%d | web_events_jsonl=%d | bytes=%d | skew=%.0f%%",
        len(orders_full),
        sample_n,
        total_bytes,
        skew_hot_ratio * 100.0,
    )
    return GeneratedDatasetPaths(
        orders_csv=orders_csv,
        web_events_jsonl=web_events_jsonl,
        products_parquet=products_parquet,
        stores_parquet=stores_parquet,
        total_orders_rows=len(orders_full),
        total_web_events_rows=sample_n,
        input_total_bytes=total_bytes,
    )
