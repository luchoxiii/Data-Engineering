"""Punto de entrada CLI (`bq-warehouse`) para validación dbt/BigQuery y ejecución analítica local."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Sequence

from .bigquery_loader import run_bigquery_raw_load
from .config import load_config
from .dbt_validator import validate_dbt_project
from .local_engine import fetch_looker_kpis, run_local_warehouse
from .logger import configure_logging, get_logger

logger = get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="bq-warehouse",
        description="Data Warehouse avanzado en BigQuery + dbt (validador DAG/OWASP y motor analítico local).",
    )
    parser.add_argument(
        "--validate-dbt",
        action="store_true",
        help="Valida dbt_project.yml, profiles.yml (OWASP A02), DAG, optimizaciones SQL y tests dbt.",
    )
    parser.add_argument(
        "--export-dag",
        action="store_true",
        help="Imprime el diagrama Mermaid del linaje DAG descubierto en dbt/models/.",
    )
    parser.add_argument(
        "--batch-file",
        action="append",
        type=Path,
        default=None,
        help="Archivo CSV de lote de pedidos (puede repetirse). Por defecto procesa orders_batch_*.csv.",
    )
    parser.add_argument(
        "--show-kpis",
        action="store_true",
        help="Muestra KPIs por canal y Top clientes (Looker Studio marts).",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Imprime el resumen de ejecución en formato JSON.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config()
        configure_logging(config.log_level)

        if args.validate_dbt or args.export_dag:
            report = validate_dbt_project(config.dbt_project_dir, config.project_root / "sql")
            if args.export_dag:
                print(report.to_mermaid())
            if not report.is_valid:
                for err in report.errors:
                    logger.error("Validación dbt fallida: %s", err)
                return 1
            logger.info(
                "Proyecto dbt-bigquery validado | modelos=%d | fuentes=%d | controles=%s",
                len(report.models_found),
                len(report.sources_found),
                ", ".join(report.checks_passed),
            )
            if args.json_summary and args.validate_dbt and not args.batch_file and not args.show_kpis:
                print(json.dumps(asdict(report), indent=2, ensure_ascii=False))
            if not args.batch_file and not args.show_kpis:
                return 0

        if config.execution_mode == "bigquery":
            bq_summary = run_bigquery_raw_load(config, batch_files=args.batch_file)
            if args.json_summary:
                print(json.dumps(asdict(bq_summary), indent=2, ensure_ascii=False))
            logger.info(
                "Siguiente paso dbt: `dbt run --project-dir dbt --profiles-dir dbt --target dev && dbt test --project-dir dbt --profiles-dir dbt --target dev`"
            )
            return 0

        summary = run_local_warehouse(config, batch_files=args.batch_file)
        if not summary.reconciliation_ok:
            logger.error("Fallo de reconciliación financiera entre fct_orders y mart_daily_kpis.")
            return 1

        if args.show_kpis:
            kpis = fetch_looker_kpis(config.warehouse_db_path)
            logger.info("KPIs Looker Studio (por canal): %s", json.dumps(kpis["by_channel"]))
            logger.info("Top Clientes LTV: %s", json.dumps(kpis["top_customers"]))

        if args.json_summary:
            print(json.dumps(asdict(summary), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        logger.error("Error ejecutando bq-warehouse: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
