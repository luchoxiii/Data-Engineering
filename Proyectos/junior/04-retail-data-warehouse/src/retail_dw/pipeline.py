"""Orquestador CLI para el Data Warehouse minorista (esquema estrella incremental)."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import dataclass, replace
from pathlib import Path

import pandas as pd

from retail_dw.config import WarehouseConfig, load_config
from retail_dw.logger import configure_logging, get_logger
from retail_dw.transform import (
    prepare_customers,
    prepare_products,
    prepare_stores,
    read_checked_csv,
    save_quarantine,
    validate_sales_facts,
)
from retail_dw.warehouse import StarSchemaWarehouse


@dataclass(frozen=True)
class WarehouseRunSummary:
    run_id: str
    backend: str
    sales_read: int
    sales_valid: int
    sales_quarantined: int
    facts_loaded: int
    kpis: dict


def run_warehouse_etl(
    config: WarehouseConfig,
    sales_files: list[Path] | None = None,
    full_refresh: bool = False,
) -> WarehouseRunSummary:
    configure_logging(config.log_level)
    logger = get_logger("retail_dw.pipeline")
    run_id = str(uuid.uuid4())

    op_dir = config.operational_data_dir
    max_mb = config.max_input_file_mb

    products_df = prepare_products(read_checked_csv(op_dir / "products.csv", max_mb))
    customers_df = prepare_customers(read_checked_csv(op_dir / "customers.csv", max_mb))
    stores_df = prepare_stores(read_checked_csv(op_dir / "stores.csv", max_mb))

    warehouse = StarSchemaWarehouse(config)
    warehouse.init_schema()
    prod_map, cust_map, store_map = warehouse.upsert_dimensions(products_df, customers_df, stores_df)

    target_sales = sales_files or sorted(op_dir.glob("sales_*.csv"))
    if not target_sales:
        raise FileNotFoundError(f"No se encontraron archivos sales_*.csv en: {op_dir}")

    sales_frames = [read_checked_csv(f, max_mb) for f in target_sales]
    raw_sales = pd.concat(sales_frames, ignore_index=True)

    # Cargar mapa completo de costos desde dim_product (incluye productos de corridas previas, evita NaN)
    product_costs = warehouse.get_product_costs()
    validation = validate_sales_facts(
        raw_df=raw_sales,
        valid_product_ids=set(prod_map),
        valid_customer_ids=set(cust_map),
        valid_store_ids=set(store_map),
        product_costs=product_costs,
    )
    save_quarantine(validation.quarantine_df, config.quarantine_dir, run_id)

    facts_loaded = warehouse.load_facts_incremental(
        valid_df=validation.valid_df,
        prod_map=prod_map,
        cust_map=cust_map,
        store_map=store_map,
        run_id=run_id,
        full_refresh=full_refresh,
    )
    kpis = warehouse.get_kpi_summary()

    logger.info(
        "ETL Data Warehouse finalizado | run_id=%s | backend=%s | leídas=%d | cargadas=%d | cuarentena=%d | ventas_netas=%.2f",
        run_id,
        config.db_backend,
        validation.rows_read,
        facts_loaded,
        len(validation.quarantine_df),
        kpis["net_revenue"],
    )
    return WarehouseRunSummary(
        run_id=run_id,
        backend=config.db_backend,
        sales_read=validation.rows_read,
        sales_valid=len(validation.valid_df),
        sales_quarantined=len(validation.quarantine_df),
        facts_loaded=facts_loaded,
        kpis=kpis,
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="ETL incremental hacia el Data Warehouse minorista en esquema estrella."
    )
    parser.add_argument(
        "--backend",
        choices=["sqlite", "postgres"],
        default=None,
        help="Sobrescribe DB_BACKEND ('sqlite' o 'postgres').",
    )
    parser.add_argument(
        "--sales-file",
        type=Path,
        action="append",
        default=None,
        help="Archivo(s) de ventas específico(s) para carga incremental.",
    )
    parser.add_argument(
        "--full-refresh",
        action="store_true",
        help="Ignora el watermark previo y reprocesa todos los registros válidos.",
    )
    parser.add_argument(
        "--show-kpis",
        action="store_true",
        help="Imprime los KPIs analíticos resultantes en JSON.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("retail_dw.pipeline")
    try:
        config = load_config()
        if args.backend:
            config = replace(config, db_backend=args.backend)
        configure_logging(config.log_level)
        summary = run_warehouse_etl(
            config=config,
            sales_files=args.sales_file,
            full_refresh=args.full_refresh,
        )
        if args.show_kpis:
            print(json.dumps(summary.kpis, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        logger.error("Error ejecutando ETL del Data Warehouse: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
