"""Capa Gold: agregaciones analíticas en Delta Lake y utilidades de Time Travel."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from lakehouse.config import LakehouseConfig
from lakehouse.logger import get_logger
from lakehouse.security import safe_table_path

logger = get_logger(__name__)

GOLD_DAILY_SCHEMA = pa.schema(
    [
        pa.field("order_date", pa.date32(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("total_orders", pa.int64(), nullable=False),
        pa.field("total_units", pa.int64(), nullable=False),
        pa.field("net_revenue", pa.float64(), nullable=False),
        pa.field("avg_order_value", pa.float64(), nullable=False),
    ]
)

GOLD_CATEGORY_SCHEMA = pa.schema(
    [
        pa.field("category", pa.string(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("total_orders", pa.int64(), nullable=False),
        pa.field("total_units", pa.int64(), nullable=False),
        pa.field("net_revenue", pa.float64(), nullable=False),
        pa.field("avg_discount_pct", pa.float64(), nullable=False),
    ]
)


@dataclass(frozen=True)
class GoldResult:
    daily_sales_path: Path
    category_perf_path: Path
    daily_rows: int
    category_rows: int
    total_completed_revenue: float


def build_gold_marts(config: LakehouseConfig) -> GoldResult:
    """Genera las tablas Delta Gold (`daily_sales_summary` y `category_performance`) desde Silver."""
    silver_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.silver_schema, "orders"
    )
    daily_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.gold_schema, "daily_sales_summary"
    )
    cat_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.gold_schema, "category_performance"
    )

    silver_df = DeltaTable(str(silver_path)).to_pandas(engine="datafusion")
    completed = silver_df.loc[silver_df["status"] == "COMPLETED"].copy()

    daily_df = (
        completed.groupby(["order_date", "region"], as_index=False)
        .agg(
            total_orders=("order_id", "count"),
            total_units=("quantity", "sum"),
            net_revenue=("net_amount", "sum"),
            avg_order_value=("net_amount", "mean"),
        )
        .sort_values(["order_date", "region"])
        .reset_index(drop=True)
    )
    daily_df["net_revenue"] = daily_df["net_revenue"].round(2)
    daily_df["avg_order_value"] = daily_df["avg_order_value"].round(2)

    cat_df = (
        completed.groupby(["category", "channel"], as_index=False)
        .agg(
            total_orders=("order_id", "count"),
            total_units=("quantity", "sum"),
            net_revenue=("net_amount", "sum"),
            avg_discount_pct=("discount_pct", "mean"),
        )
        .sort_values("net_revenue", ascending=False)
        .reset_index(drop=True)
    )
    cat_df["net_revenue"] = cat_df["net_revenue"].round(2)
    cat_df["avg_discount_pct"] = cat_df["avg_discount_pct"].round(2)

    daily_path.parent.mkdir(parents=True, exist_ok=True)
    daily_arrow = (
        pa.Table.from_pylist([], schema=GOLD_DAILY_SCHEMA)
        if daily_df.empty
        else pa.Table.from_pandas(daily_df, schema=GOLD_DAILY_SCHEMA, preserve_index=False)
    )
    cat_arrow = (
        pa.Table.from_pylist([], schema=GOLD_CATEGORY_SCHEMA)
        if cat_df.empty
        else pa.Table.from_pandas(cat_df, schema=GOLD_CATEGORY_SCHEMA, preserve_index=False)
    )
    write_deltalake(str(daily_path), daily_arrow, mode="overwrite", schema_mode="overwrite")
    write_deltalake(str(cat_path), cat_arrow, mode="overwrite", schema_mode="overwrite")

    total_rev = round(float(completed["net_amount"].sum()), 2) if not completed.empty else 0.0
    logger.info(
        "Gold Delta marts actualizados | daily_rows=%d | category_rows=%d | completed_revenue=%.2f",
        len(daily_df),
        len(cat_df),
        total_rev,
    )
    return GoldResult(
        daily_sales_path=daily_path,
        category_perf_path=cat_path,
        daily_rows=len(daily_df),
        category_rows=len(cat_df),
        total_completed_revenue=total_rev,
    )


def read_silver_time_travel(config: LakehouseConfig, version: int) -> pd.DataFrame:
    """Consulta una versión histórica exacta de `silver/orders` usando Delta Time Travel."""
    silver_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.silver_schema, "orders"
    )
    return DeltaTable(str(silver_path), version=version).to_pandas(engine="datafusion")


def get_silver_history(config: LakehouseConfig) -> list[dict[str, Any]]:
    """Devuelve el historial transaccional ACID (`_delta_log`) de `silver/orders`."""
    silver_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.silver_schema, "orders"
    )
    return list(DeltaTable(str(silver_path)).history())
