"""Generador sintético determinístico de canastas retail con clusters de afinidad para grafos Neo4j."""

from __future__ import annotations

import random
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

# 4 clusters naturales de afinidad de productos (comunidades Louvain bien diferenciadas + cross-sell)
CATALOG_CLUSTERS: dict[str, list[tuple[str, str, str, float]]] = {
    "coffee_bakery": [
        ("PRD-101", "Espresso Roast Beans 1kg", "Coffee", 24.50),
        ("PRD-102", "Oat Barista Milk 1L", "Dairy_Alt", 4.90),
        ("PRD-103", "Artisan Butter Croissant", "Bakery", 3.80),
        ("PRD-104", "Ceramic Pour-Over Dripper", "Coffee", 32.00),
        ("PRD-105", "Paper V60 Filters 100pk", "Coffee", 9.50),
        ("PRD-106", "Dark Chocolate Biscotti", "Bakery", 7.20),
    ],
    "tech_office": [
        ("PRD-201", "Mechanical Keyboard TKL", "Electronics", 98.00),
        ("PRD-202", "Ergonomic Vertical Mouse", "Electronics", 54.00),
        ("PRD-203", "USB-C 8-in-1 Docking Hub", "Accessories", 46.50),
        ("PRD-204", "Aluminum Laptop Stand", "Office", 38.00),
        ("PRD-205", "Noise-Cancelling Headset", "Electronics", 145.00),
        ("PRD-206", "Desk Mat Wool Felt", "Office", 26.00),
    ],
    "fitness_nutrition": [
        ("PRD-301", "Whey Protein Isolate 2kg", "Nutrition", 58.00),
        ("PRD-302", "Creatine Monohydrate 500g", "Nutrition", 24.00),
        ("PRD-303", "Insulated Shaker Bottle", "Fitness", 16.50),
        ("PRD-304", "Resistance Bands Pro Set", "Fitness", 29.00),
        ("PRD-305", "Electrolyte Hydration Mix", "Nutrition", 19.50),
        ("PRD-306", "Non-Slip Yoga Mat 6mm", "Fitness", 42.00),
    ],
    "gourmet_wine": [
        ("PRD-401", "Malbec Reserva Mendoza", "Wine", 28.00),
        ("PRD-402", "Aged Parmigiano 250g", "Deli", 14.50),
        ("PRD-403", "Extra Virgin Olive Oil 500ml", "Gourmet", 18.00),
        ("PRD-404", "Sourdough Rustic Loaf", "Bakery", 6.50),
        ("PRD-405", "Prosciutto Crudo 150g", "Deli", 12.90),
        ("PRD-406", "Crystal Wine Glass Set", "Home", 36.00),
    ],
}

STORES: tuple[tuple[str, str, str], ...] = (
    ("STR-01", "ecommerce", "AR"),
    ("STR-02", "ecommerce", "US"),
    ("STR-03", "mobile_app", "ES"),
    ("STR-04", "flagship_pos", "MX"),
)
SEGMENTS: tuple[str, ...] = ("vip", "loyal", "regular", "new")


@dataclass(frozen=True)
class DatasetStats:
    total_raw_rows: int
    unique_orders_generated: int
    duplicate_rows_injected: int
    invalid_rows_injected: int


def generate_retail_order_lines(
    total_orders: int = 1200,
    seed: int = 42,
    num_customers: int = 120,
    duplicate_rate: float = 0.03,
    invalid_rate: float = 0.02,
) -> tuple[list[dict[str, Any]], DatasetStats]:
    """Genera líneas de orden sintéticas con afinidades realistas, duplicados y filas inválidas para cuarentena."""
    if isinstance(total_orders, bool) or not isinstance(total_orders, int) or not (20 <= total_orders <= 250_000):
        raise ValueError(f"total_orders fuera de rango [20, 250000]: {total_orders!r}")
    if isinstance(num_customers, bool) or not isinstance(num_customers, int) or num_customers < 1:
        raise ValueError(
            f"num_customers debe ser un entero >= 1 para generar órdenes (recibido: {num_customers!r})"
        )
    total_products = sum(len(items) for items in CATALOG_CLUSTERS.values())
    if total_orders > 0 and total_products < 1:
        raise ValueError(
            f"num_products en el catálogo debe ser >= 1 cuando total_orders > 0 (recibido: {total_products})"
        )

    rng = random.Random(seed)
    cluster_names = tuple(CATALOG_CLUSTERS.keys())
    customer_primary_cluster = {
        idx: cluster_names[(idx - 1) % len(cluster_names)] for idx in range(1, num_customers + 1)
    }
    customer_segment = {idx: SEGMENTS[idx % len(SEGMENTS)] for idx in range(1, num_customers + 1)}
    base_ts = datetime(2025, 4, 1, 9, 0, 0, tzinfo=timezone.utc)

    rows: list[dict[str, Any]] = []
    valid_sample: list[dict[str, Any]] = []
    dup_injected = 0
    invalid_injected = 0

    for order_idx in range(1, total_orders + 1):
        cust_num = rng.randint(1, num_customers)
        cust_id = f"CUST-{cust_num:04d}"
        email = f"synthetic.user{cust_num:04d}@retail-graph.example"
        store_id, channel, country = STORES[cust_num % len(STORES)]
        order_id = f"ORD-{order_idx:07d}"
        order_ts = (base_ts + timedelta(minutes=order_idx * 3)).strftime("%Y-%m-%dT%H:%M:%SZ")

        # 88% de las compras dentro del cluster principal del cliente; 12% puente cross-cluster
        primary_cluster = customer_primary_cluster[cust_num]
        primary_items = CATALOG_CLUSTERS[primary_cluster]
        basket_size = rng.choice((2, 2, 3, 3, 4))
        chosen = rng.sample(primary_items, k=min(basket_size, len(primary_items)))

        if rng.random() < 0.12:
            other_cluster = rng.choice([c for c in cluster_names if c != primary_cluster])
            bridge_item = rng.choice(CATALOG_CLUSTERS[other_cluster])
            chosen[-1] = bridge_item

        for prod_id, prod_name, category, unit_price in chosen:
            qty = rng.choice((1, 1, 1, 2, 3))
            row = {
                "order_id": order_id,
                "customer_id": cust_id,
                "customer_email": email,
                "segment": customer_segment[cust_num],
                "store_id": store_id,
                "channel": channel,
                "country": country,
                "product_id": prod_id,
                "product_name": prod_name,
                "category": category,
                "quantity": qty,
                "unit_price_usd": unit_price,
                "currency": "USD",
                "order_ts": order_ts,
            }
            rows.append(row)
            if len(valid_sample) < 250:
                valid_sample.append(row)

        # Inyectar duplicado exacto controlado (prueba idempotencia MERGE)
        if valid_sample and rng.random() < duplicate_rate:
            rows.append(dict(rng.choice(valid_sample)))
            dup_injected += 1

        # Inyectar registros corruptos / negativos / CSV injection (prueba cuarentena + PII redaction)
        if rng.random() < invalid_rate:
            bad_mode = invalid_injected % 3
            if bad_mode == 0:
                rows.append(
                    {
                        "order_id": f"ORD-BAD-{order_idx:05d}",
                        "customer_id": cust_id,
                        "customer_email": email,
                        "segment": "regular",
                        "store_id": store_id,
                        "channel": channel,
                        "country": country,
                        "product_id": "PRD-101",
                        "product_name": "=CMD|' /C calc'!A0",
                        "category": "Coffee",
                        "quantity": -4,
                        "unit_price_usd": 24.50,
                        "currency": "USD",
                        "order_ts": order_ts,
                    }
                )
            elif bad_mode == 1:
                rows.append(
                    {
                        "order_id": f"ORD-NULL-{order_idx:05d}",
                        "customer_id": "",
                        "customer_email": "leak.test@retail-graph.example",
                        "segment": "new",
                        "store_id": store_id,
                        "channel": channel,
                        "country": country,
                        "product_id": "PRD-201",
                        "product_name": "Broken Row",
                        "category": "Electronics",
                        "quantity": 1,
                        "unit_price_usd": 0.0,
                        "currency": "USD",
                        "order_ts": "not-a-timestamp",
                    }
                )
            else:
                rows.append(
                    {
                        "order_id": f"ORD-INJ-{order_idx:05d}",
                        "customer_id": "CUST-0001' RETURN 1//",
                        "customer_email": email,
                        "segment": "vip",
                        "store_id": store_id,
                        "channel": channel,
                        "country": country,
                        "product_id": "PRD-301",
                        "product_name": "Cypher Injection Attempt",
                        "category": "Nutrition",
                        "quantity": 1,
                        "unit_price_usd": 58.00,
                        "currency": "USD",
                        "order_ts": order_ts,
                    }
                )
            invalid_injected += 1

    return rows, DatasetStats(
        total_raw_rows=len(rows),
        unique_orders_generated=total_orders,
        duplicate_rows_injected=dup_injected,
        invalid_rows_injected=invalid_injected,
    )
