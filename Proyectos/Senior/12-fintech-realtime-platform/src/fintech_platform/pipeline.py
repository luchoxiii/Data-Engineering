"""Orquestador y CLI `fintech-platform` (streaming en tiempo real, pruebas de carga y reprocesamiento)."""

from __future__ import annotations

import argparse
import dataclasses
from datetime import datetime
import json
import sys

from .broker import build_broker
from .config import FintechConfig, load_config
from .flink_engine import (
    FintechProcessingReport,
    ReprocessReport,
    process_fintech_stream,
    reprocess_from_delta_ledger,
)
from .logger import get_logger
from .producer import GeneratorStats, generate_fintech_stream
from .validator import validate_fintech_artifacts

logger = get_logger(__name__)


def run_fintech_pipeline(
    config: FintechConfig,
    total_events: int | None = None,
    seed: int = 42,
    *,
    engine_runtime: str = "python_local",
    reference_time_utc: datetime | None = None,
    max_future_skew_seconds: int | None = None,
) -> tuple[GeneratorStats, FintechProcessingReport]:
    """Ejecuta el simulador local Python o bloquea con error explícito si se solicita un cluster Flink distribuido."""
    if engine_runtime == "flink_cluster":
        raise RuntimeError(
            "engine_runtime='flink_cluster' requiere desplegar el job distribuido en Apache Flink "
            "(ver compose.yaml + flink/fraud_detection_job.sql + flink/pyflink_job.py). "
            "El motor Python local no sustituye un cluster Flink distribuido."
        )
    if engine_runtime != "python_local":
        raise ValueError(f"engine_runtime inválido: '{engine_runtime}'. Use 'python_local' o 'flink_cluster'.")
    n = total_events if total_events is not None else config.default_events_count
    if not (20 <= n <= 500_000):
        raise ValueError(f"total_events fuera de rango [20, 500000]: {n}")

    broker = build_broker(
        config.stream_mode,
        config.num_partitions,
        config.kafka_bootstrap_servers,
        kafka_group_id=config.kafka_group_id,
        kafka_security_protocol=config.kafka_security_protocol,
        kafka_sasl_mechanism=config.kafka_sasl_mechanism,
        kafka_sasl_username=config.kafka_sasl_username,
        kafka_sasl_password=config.kafka_sasl_password,
        kafka_ssl_ca_location=config.kafka_ssl_ca_location,
        connect_timeout_ms=config.connect_timeout_ms,
        poll_timeout_seconds=config.poll_timeout_seconds,
    )
    try:
        gen_stats = generate_fintech_stream(broker, config.tx_topic, total_events=n, seed=seed)
        broker.flush()
        proc_report = process_fintech_stream(
            broker,
            config,
            reference_time_utc=reference_time_utc,
            max_future_skew_seconds=max_future_skew_seconds,
        )
        # Garantiza entrega y superficie de errores de alertas (fintech.fraud.alerts) y DLQ antes de cerrar
        broker.flush()
    finally:
        broker.close()
    return gen_stats, proc_report


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="fintech-platform",
        description="Plataforma fintech en tiempo real: Kafka + Flink stateful + Delta Lake + BigQuery/Redshift.",
    )
    parser.add_argument("--validate-fintech", action="store_true", help="Audita Flink, Kafka Compose, PCI-DSS y OWASP.")
    parser.add_argument("--events", type=int, default=None, help="Cantidad de transacciones sintéticas (20 a 500000).")
    parser.add_argument("--load-test", action="store_true", help="Ejecuta prueba de carga de 10,000 transacciones.")
    parser.add_argument("--reprocess", action="store_true", help="Re-procesa el ledger Delta Lake sin duplicar datos.")
    parser.add_argument("--mode", choices=("memory", "kafka"), default=None)
    parser.add_argument("--warehouse", choices=("sqlite", "bigquery", "redshift"), default=None)
    parser.add_argument("--engine-runtime", choices=("python_local", "flink_cluster"), default="python_local")
    parser.add_argument("--json-summary", action="store_true", help="Imprime métricas completas en JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.mode:
            config = dataclasses.replace(config, stream_mode=args.mode)
        if args.warehouse:
            config = dataclasses.replace(config, warehouse_mode=args.warehouse)

        if args.validate_fintech:
            report = validate_fintech_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos Fintech validados (%d controles): %s",
                    len(report.checks_passed),
                    ", ".join(report.checks_passed),
                )
            if not report.passed:
                for err in report.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        if args.reprocess:
            rep: ReprocessReport = reprocess_from_delta_ledger(config)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(rep), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Re-procesamiento Delta v%d OK | txs=%d | alertas=%d | ledger=%d",
                    rep.delta_version_replayed,
                    rep.transactions_replayed,
                    rep.alerts_recomputed,
                    rep.serving_ledger_count,
                )
            return 0

        events_n = 10_000 if args.load_test else args.events
        gen, proc = run_fintech_pipeline(config, total_events=events_n, engine_runtime=args.engine_runtime)
        if args.json_summary:
            print(
                json.dumps(
                    {"producer": dataclasses.asdict(gen), "flink_engine": dataclasses.asdict(proc)},
                    indent=2,
                    ensure_ascii=False,
                )
            )
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI fintech-platform: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
