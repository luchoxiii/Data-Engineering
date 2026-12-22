"""Orquestador CLI Medallion (Bronze -> Silver ACID MERGE -> Gold -> Optimize)."""

from __future__ import annotations

import argparse
import json
import sys
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path

from lakehouse.bronze import ingest_bronze_batch
from lakehouse.config import LakehouseConfig, load_config
from lakehouse.gold import build_gold_marts
from lakehouse.logger import configure_logging, get_logger
from lakehouse.optimize import OptimizationBenchmark, optimize_silver_and_benchmark
from lakehouse.security import validate_governance_artifacts
from lakehouse.silver import process_silver_merge


@dataclass(frozen=True)
class MedallionRunSummary:
    run_id: str
    bronze_rows_appended: int
    bronze_version: int
    silver_rows_valid: int
    silver_rows_quarantined: int
    silver_duplicates_removed: int
    silver_version: int
    gold_daily_rows: int
    gold_category_rows: int
    gold_completed_revenue: float
    optimization: dict | None = None


def run_medallion_pipeline(
    config: LakehouseConfig,
    batch_files: list[Path] | None = None,
    run_optimize: bool = False,
) -> MedallionRunSummary:
    """Ejecuta el flujo completo Bronze -> Silver (ACID MERGE) -> Gold (+ Optimize opcional)."""
    configure_logging(config.log_level)
    logger = get_logger("lakehouse.pipeline")
    run_id = str(uuid.uuid4())

    files = batch_files or sorted(config.landing_data_dir.glob("*.csv"))
    bronze_res = ingest_bronze_batch(config, batch_files=files, batch_id=run_id)
    silver_res = process_silver_merge(config, run_id=run_id, batch_id=run_id)
    gold_res = build_gold_marts(config)

    opt_res: OptimizationBenchmark | None = None
    if run_optimize:
        opt_res = optimize_silver_and_benchmark(config)

    summary = MedallionRunSummary(
        run_id=run_id,
        bronze_rows_appended=bronze_res.rows_appended,
        bronze_version=bronze_res.delta_version,
        silver_rows_valid=silver_res.rows_valid,
        silver_rows_quarantined=silver_res.rows_quarantined,
        silver_duplicates_removed=silver_res.duplicates_removed,
        silver_version=silver_res.delta_version,
        gold_daily_rows=gold_res.daily_rows,
        gold_category_rows=gold_res.category_rows,
        gold_completed_revenue=gold_res.total_completed_revenue,
        optimization=asdict(opt_res) if opt_res else None,
    )
    logger.info(
        "Medallion Lakehouse finalizado | run_id=%s | bronze_v=%d | silver_v=%d | gold_rev=%.2f",
        summary.run_id,
        summary.bronze_version,
        summary.silver_version,
        summary.gold_completed_revenue,
    )
    return summary


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Lakehouse Medallion (Bronze -> Silver ACID MERGE -> Gold) con Delta Lake."
    )
    parser.add_argument(
        "--batch-file",
        type=Path,
        action="append",
        default=None,
        help="Archivo(s) CSV específico(s) en landing (por defecto todos los *.csv de data/landing).",
    )
    parser.add_argument(
        "--optimize",
        action="store_true",
        help="Ejecuta Delta OPTIMIZE Z-ORDER sobre Silver y reporta benchmark antes/después.",
    )
    parser.add_argument(
        "--validate-governance",
        action="store_true",
        help="Valida únicamente Unity Catalog SQL y databricks.yml (RBAC + OWASP).",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Imprime el resumen de ejecución en JSON.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    logger = get_logger("lakehouse.pipeline")
    try:
        config = load_config()
        configure_logging(config.log_level)

        if args.validate_governance:
            report = validate_governance_artifacts(config.project_root)
            if not report.is_valid:
                for err in report.errors:
                    logger.error("Gobernanza inválida: %s", err)
                return 1
            logger.info("Gobernanza Unity Catalog & DAB OK: %s", ", ".join(report.checks_passed))
            return 0

        summary = run_medallion_pipeline(
            config=config,
            batch_files=args.batch_file,
            run_optimize=args.optimize,
        )
        if args.json_summary:
            print(json.dumps(asdict(summary), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        logger.error("Error ejecutando el pipeline Medallion: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
