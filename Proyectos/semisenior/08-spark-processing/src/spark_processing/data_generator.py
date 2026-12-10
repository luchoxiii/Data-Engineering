"""Generador reproducible multi-formato (CSV + Parquet + JSONL) acelerado con Rust/Polars."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    import polars as _pl
except ImportError:  # pragma: no cover - fallback a Pandas/PyArrow
    _pl = None

from .logger import get_logger
from .parquet_io import validate_parquet_codec

logger = get_logger(__name__)

REGIONS = ("LATAM_SOUTH", "LATAM_NORTH", "NORTH_AMERICA", "EUROPE")
CHANNELS = ("web", "mobile", "marketplace", "store")
CATEGORIES = ("electronics", "home_office", "sports", "apparel", "accessories")


@dataclass(frozen=True)
class GeneratedDatasetPaths:
    orders_csv: Path
    orders_parquet: Path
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
    parquet_codec: str = "snappy",
) -> GeneratedDatasetPaths:
    """Genera un dataset reproducible multi-formato (CSV, Parquet y JSONL) con claves calientes (skew)."""
    codec = validate_parquet_codec(parquet_codec)
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)

    # 1. Dimensión de productos (Parquet)
    n_products = 40
    prod_ids = np.array([f"PROD-{i:04d}" for i in range(1, n_products + 1)])
    prod_cats = [CATEGORIES[i % len(CATEGORIES)] for i in range(n_products)]
    unit_costs = np.round(rng.uniform(15.0, 420.0, size=n_products), 2)
    list_prices = np.round(unit_costs * rng.uniform(1.30, 2.10, size=n_products), 2)
    products_data = {
        "product_id": prod_ids.tolist(),
        "product_name": [f"Item {cat.title()} {idx:02d}" for idx, cat in enumerate(prod_cats, 1)],
        "category": prod_cats,
        "unit_cost": unit_costs,
        "list_price": list_prices,
    }
    products_parquet = output_dir / "products.parquet"
    if _pl is not None:
        _pl.DataFrame(products_data).write_parquet(products_parquet, compression=codec, statistics=True)
    else:
        pq.write_table(
            pa.Table.from_pandas(pd.DataFrame(products_data), preserve_index=False),
            products_parquet,
            compression=codec,
            write_statistics=True,
        )

    # 2. Dimensión de tiendas / regiones (Parquet)
    n_stores = 16
    store_ids = np.array([f"STR-{i:03d}" for i in range(1, n_stores + 1)])
    stores_data = {
        "store_id": store_ids.tolist(),
        "store_name": [f"Hub Store {i:03d}" for i in range(1, n_stores + 1)],
        "region": [REGIONS[i % len(REGIONS)] for i in range(n_stores)],
        "tier": ["flagship" if i % 4 == 0 else "standard" for i in range(n_stores)],
    }
    stores_parquet = output_dir / "stores.parquet"
    if _pl is not None:
        _pl.DataFrame(stores_data).write_parquet(stores_parquet, compression=codec, statistics=True)
    else:
        pq.write_table(
            pa.Table.from_pandas(pd.DataFrame(stores_data), preserve_index=False),
            stores_parquet,
            compression=codec,
            write_statistics=True,
        )

    # 3. Pedidos con data skew controlado (CSV + copia columnar Parquet)
    n_hot = int(num_orders * skew_hot_ratio)
    n_regular = num_orders - n_hot
    regular_pool = np.array([f"CUST-{i:05d}" for i in range(1, 1501)])
    hot_customers = np.full(n_hot, "CUST-HOT-0001", dtype=object)
    regular_customers = rng.choice(regular_pool, size=n_regular, replace=True)
    customer_ids = np.concatenate([hot_customers, regular_customers])
    rng.shuffle(customer_ids)

    base_date = date(2025, 1, 1)
    date_pool = np.array([(base_date + timedelta(days=d)).isoformat() for d in range(90)])
    day_offsets = rng.integers(0, 90, size=num_orders)
    order_dates = date_pool[day_offsets]

    chosen_prod_idx = rng.integers(0, n_products, size=num_orders)
    chosen_store_idx = rng.integers(0, n_stores, size=num_orders)
    quantities = rng.integers(1, 6, size=num_orders)
    price_pool = np.array([f"{p:.2f}" for p in list_prices])
    discounts = rng.choice(np.array(["0.0", "5.0", "10.0", "15.0"]), size=num_orders, p=[0.55, 0.20, 0.15, 0.10])
    channels = rng.choice(np.array(CHANNELS), size=num_orders, p=[0.42, 0.30, 0.18, 0.10])
    statuses = rng.choice(np.array(["completed", "cancelled"]), size=num_orders, p=[0.92, 0.08])
    notes_pool = np.array([f"note_{i}" for i in range(50)])

    order_ids = [f"SPK-2025-{i:07d}" for i in range(1, num_orders + 1)]
    prod_col = prod_ids[chosen_prod_idx]
    store_col = store_ids[chosen_store_idx]
    qty_col = quantities.astype(str)
    price_col = price_pool[chosen_prod_idx]
    notes_col = notes_pool[np.arange(num_orders) % 50]

    dirty_list = [
        (
            "SPK-BAD-0001",
            "2025-01-15",
            "CUST-00001",
            "PROD-0001",
            "STR-001",
            "web",
            "completed",
            "-5",
            "100.00",
            "0.0",
            "=CMD|' /C calc'!A0",
        ),
        (
            "SPK-BAD-0002",
            "invalid-date",
            "CUST-00002",
            "PROD-0002",
            "STR-002",
            "mobile",
            "completed",
            "2",
            "50.00",
            "120.0",
            "bad_discount_and_date",
        ),
        (
            order_ids[0],
            str(order_dates[0]),
            str(customer_ids[0]),
            str(prod_col[0]),
            str(store_col[0]),
            str(channels[0]),
            str(statuses[0]),
            str(qty_col[0]),
            str(price_col[0]),
            str(discounts[0]),
            str(notes_col[0]),
        ),
    ]

    orders_csv = output_dir / "orders.csv"
    orders_parquet = output_dir / "orders.parquet"
    total_orders = num_orders + len(dirty_list)

    if _pl is not None:
        base_pl = _pl.DataFrame(
            {
                "order_id": order_ids,
                "order_date": order_dates.tolist(),
                "customer_id": customer_ids.tolist(),
                "product_id": prod_col.tolist(),
                "store_id": store_col.tolist(),
                "channel": channels.tolist(),
                "status": statuses.tolist(),
                "quantity": qty_col.tolist(),
                "unit_price": price_col.tolist(),
                "discount_pct": discounts.tolist(),
                "extra_notes": notes_col.tolist(),
            }
        )
        dirty_pl = _pl.DataFrame(
            {
                col: [row[idx] for row in dirty_list]
                for idx, col in enumerate(base_pl.columns)
            }
        )
        orders_pl = _pl.concat([base_pl, dirty_pl], how="vertical")
        # Escritura CSV y Parquet nativa en Rust (multi-hilo)
        orders_pl.write_csv(orders_csv)
        orders_pl.write_parquet(orders_parquet, compression=codec, statistics=True)
    else:
        base_pd = pd.DataFrame(
            {
                "order_id": order_ids,
                "order_date": order_dates,
                "customer_id": customer_ids,
                "product_id": prod_col,
                "store_id": store_col,
                "channel": channels,
                "status": statuses,
                "quantity": qty_col,
                "unit_price": price_col,
                "discount_pct": discounts,
                "extra_notes": notes_col,
            }
        )
        dirty_pd = pd.DataFrame(dirty_list, columns=base_pd.columns)
        orders_full = pd.concat([base_pd, dirty_pd], ignore_index=True)
        orders_full.to_csv(orders_csv, index=False)
        pq.write_table(
            pa.Table.from_pandas(orders_full.astype(str), preserve_index=False),
            orders_parquet,
            compression=codec,
            use_dictionary=True,
            write_statistics=True,
        )

    # 4. Eventos web (JSON Lines — escritor NDJSON nativo Rust si Polars está disponible)
    sample_n = max(100, num_orders // 2)
    sample_order_ids = order_ids[:sample_n]
    event_types = rng.choice(np.array(["page_view", "add_to_cart", "checkout"]), size=sample_n, p=[0.5, 0.3, 0.2])
    latencies = np.round(rng.uniform(40.0, 950.0, size=sample_n), 1)
    devices = np.where(latencies > 500.0, "mobile", "desktop")
    web_events_jsonl = output_dir / "web_events.jsonl"
    if _pl is not None:
        _pl.DataFrame(
            {
                "order_id": sample_order_ids,
                "event_type": event_types.tolist(),
                "latency_ms": latencies,
                "device": devices.tolist(),
            }
        ).write_ndjson(web_events_jsonl)
    else:
        lines = [
            f'{{"order_id":"{oid}","event_type":"{etype}","latency_ms":{lat:.1f},"device":"{dev}"}}\n'
            for oid, etype, lat, dev in zip(sample_order_ids, event_types, latencies, devices)
        ]
        web_events_jsonl.write_text("".join(lines), encoding="utf-8")

    total_bytes = sum(
        p.stat().st_size for p in (orders_csv, web_events_jsonl, products_parquet, stores_parquet)
    )
    logger.info(
        "Dataset multi-formato generado | orders_csv=%d | orders_parquet=%dB | web_events_jsonl=%d | codec=%s | skew=%.0f%%",
        total_orders,
        orders_parquet.stat().st_size,
        sample_n,
        codec,
        skew_hot_ratio * 100.0,
    )
    return GeneratedDatasetPaths(
        orders_csv=orders_csv,
        orders_parquet=orders_parquet,
        web_events_jsonl=web_events_jsonl,
        products_parquet=products_parquet,
        stores_parquet=stores_parquet,
        total_orders_rows=total_orders,
        total_web_events_rows=sample_n,
        input_total_bytes=total_bytes,
    )
