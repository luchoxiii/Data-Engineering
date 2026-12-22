"""Punto de entrada CLI (`stream-pipeline`) para validación y ejecución de streaming Kafka/GCP."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, replace
from typing import Sequence

from .broker import build_broker
from .config import load_config
from .consumer import consume_and_process_stream
from .logger import configure_logging, get_logger
from .producer import produce_order_events
from .stream_validator import validate_streaming_artifacts

logger = get_logger(__name__)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="stream-pipeline",
        description="Pipeline de streaming en tiempo real con Kafka, Pub/Sub, Dataflow y BigQuery.",
    )
    parser.add_argument(
        "--validate-streaming",
        action="store_true",
        help="Valida contrato JSON Schema, Dataflow Beam, DDL BigQuery, Compose y controles OWASP.",
    )
    parser.add_argument(
        "--broker",
        choices=("memory", "kafka", "pubsub"),
        default=None,
        help="Sobreescribe STREAM_BROKER_MODE ('memory' local, 'kafka' o 'pubsub').",
    )
    parser.add_argument(
        "--sink",
        choices=("sqlite", "bigquery"),
        default=None,
        help="Sobreescribe SINK_MODE ('sqlite' local o 'bigquery').",
    )
    parser.add_argument(
        "--events",
        type=int,
        default=None,
        help="Cantidad de eventos sintéticos a publicar y consumir (10 a 500,000).",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=None,
        help="Número de particiones del topic principal (1 a 128).",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Imprime el reporte completo de latencia, throughput, DLQ y alertas en JSON.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = load_config()
        configure_logging(config.log_level)

        overrides: dict[str, object] = {}
        if args.broker is not None:
            overrides["broker_mode"] = args.broker
        if args.sink is not None:
            overrides["sink_mode"] = args.sink
        if args.events is not None:
            overrides["default_events_count"] = args.events
        if args.partitions is not None:
            overrides["num_partitions"] = args.partitions
        if overrides:
            config = replace(config, **overrides)  # type: ignore[arg-type]

        if args.validate_streaming:
            val = validate_streaming_artifacts(config.project_root)
            if not val.is_valid:
                for err in val.errors:
                    logger.error("Validación streaming fallida: %s", err)
                return 1
            logger.info(
                "Artefactos Kafka/GCP validados (%d controles): %s",
                len(val.checks_passed),
                ", ".join(val.checks_passed),
            )
            if args.json_summary and args.events is None and args.broker is None:
                print(json.dumps(asdict(val), indent=2, ensure_ascii=False))
            if args.events is None and args.broker is None:
                return 0

        broker = build_broker(
            broker_mode=config.broker_mode,
            num_partitions=config.num_partitions,
            bootstrap_servers=config.kafka_bootstrap_servers,
            gcp_project_id=config.gcp.project_id,
            pubsub_subscription=config.gcp.pubsub_subscription,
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
            prod_stats = produce_order_events(
                broker=broker,
                topic=config.active_main_topic,
                total_events=config.default_events_count,
            )
            broker.flush()
            report = consume_and_process_stream(broker=broker, config=config)
            broker.flush()
        finally:
            broker.close()

        if args.json_summary:
            payload = {"producer": asdict(prod_stats), "consumer": asdict(report)}
            print(json.dumps(payload, indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:
        logger.error("Error ejecutando stream-pipeline: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
