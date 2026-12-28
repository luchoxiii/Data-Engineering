"""Punto de entrada CLI (`spark-benchmark`) para validación PySpark y benchmarks distribuidos."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, replace
from typing import Sequence

from .config import load_config
from .local_engine import run_local_benchmark
from .logger import configure_logging, get_logger
from .spark_validator import validate_spark_artifacts

logger = get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="spark-benchmark",
        description="Procesamiento distribuido con Spark/PySpark: skew, salting, broadcast y benchmarks Parquet.",
    )
    parser.add_argument(
        "--validate-spark",
        action="store_true",
        help="Audita spark_job.py, notebook PySpark y configuraciones EMR/Databricks contra reglas OWASP.",
    )
    parser.add_argument(
        "--engine",
        choices=("local", "spark"),
        default=None,
        help="Sobreescribe EXECUTION_ENGINE ('local' sin JVM o 'spark' con PySpark real).",
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=None,
        help="Cantidad de pedidos sintéticos a generar (100 a 5,000,000).",
    )
    parser.add_argument(
        "--skew-ratio",
        type=float,
        default=None,
        help="Proporción de filas concentradas en clave caliente (0.0 a 0.95).",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=None,
        help="Cantidad de particiones lógicas para evaluación de skew (2 a 256).",
    )
    parser.add_argument(
        "--salt-buckets",
        type=int,
        default=None,
        help="Cantidad de buckets de salting (2 a 64).",
    )
    parser.add_argument(
        "--parquet-codec",
        choices=("snappy", "zstd", "gzip"),
        default=None,
        help="Códec de compresión Parquet de salida (snappy, zstd o gzip).",
    )
    parser.add_argument(
        "--fast",
        action="store_true",
        help="Omite la línea base lenta fila-a-fila y ejecuta directo el procesamiento optimizado + Parquet.",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Imprime el reporte completo de skew y benchmark en formato JSON.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config()
        configure_logging(config.log_level)

        overrides: dict[str, object] = {}
        if args.engine is not None:
            overrides["execution_engine"] = args.engine
        if args.rows is not None:
            overrides["dataset_rows"] = args.rows
        if args.skew_ratio is not None:
            overrides["skew_hot_ratio"] = args.skew_ratio
        if args.partitions is not None:
            overrides["num_partitions"] = args.partitions
        if args.salt_buckets is not None:
            overrides["salt_buckets"] = args.salt_buckets
        if args.parquet_codec is not None:
            overrides["parquet_codec"] = args.parquet_codec
        if args.fast:
            overrides["skip_unoptimized"] = True
        if overrides:
            config = replace(config, **overrides)  # type: ignore[arg-type]

        if args.validate_spark:
            val = validate_spark_artifacts(config.project_root)
            if not val.is_valid:
                for err in val.errors:
                    logger.error("Validación Spark fallida: %s", err)
                return 1
            logger.info(
                "Artefactos PySpark/Cloud validados (%d controles): %s",
                len(val.checks_passed),
                ", ".join(val.checks_passed),
            )
            if args.json_summary and args.rows is None and args.engine is None:
                print(json.dumps(asdict(val), indent=2, ensure_ascii=False))
            if args.rows is None and args.engine is None:
                return 0

        if config.execution_engine == "spark":
            from .spark_job import run_pyspark_job

            spark_result = run_pyspark_job(config)
            if args.json_summary:
                print(json.dumps(spark_result, indent=2, ensure_ascii=False))
            return 0

        report = run_local_benchmark(config)
        if not report.equivalence_ok:
            logger.error("Discrepancia numérica detectada entre ejecución no optimizada y optimizada.")
            return 1

        if args.json_summary:
            print(json.dumps(asdict(report), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        logger.error("Error ejecutando spark-benchmark: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
