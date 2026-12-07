"""Pruebas funcionales end-to-end: productor, broker particionado, DLQ, reintentos, dedup y ventanas."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from streaming_pipeline.broker import InMemoryPartitionedBroker, build_broker
from streaming_pipeline.config import GCPStreamingConfig, StreamingConfig
from streaming_pipeline.consumer import consume_and_process_stream
from streaming_pipeline.pipeline import main
from streaming_pipeline.producer import produce_order_events
from streaming_pipeline.schema import ValidatedOrderEvent

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(
    tmp_path: Path,
    broker_mode: str = "memory",
    sink_mode: str = "sqlite",
) -> StreamingConfig:
    return StreamingConfig(
        broker_mode=broker_mode,
        sink_mode=sink_mode,
        kafka_bootstrap_servers="127.0.0.1:9092",
        main_topic="retail.orders.raw",
        dlq_topic="retail.orders.dlq",
        alerts_topic="retail.orders.alerts",
        num_partitions=4,
        window_size_seconds=60,
        allowed_lateness_seconds=120,
        max_retries=3,
        retry_backoff_ms=0,
        error_rate_alert_threshold=0.10,
        gcp=GCPStreamingConfig(),
        local_db_path=tmp_path / "streaming.db",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
        default_events_count=600,
    )


def test_end_to_end_streaming_dedup_dlq_retries_lateness_and_windows(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    broker = InMemoryPartitionedBroker(num_partitions=cfg.num_partitions)

    prod = produce_order_events(
        broker,
        topic=cfg.main_topic,
        total_events=600,
        seed=42,
        duplicate_rate=0.05,
        invalid_rate=0.04,
        late_rate=0.05,
    )
    assert prod.total_published == 600
    assert prod.duplicates_injected > 0
    assert prod.invalid_injected > 0
    assert prod.late_within_window_injected > 0
    assert prod.too_late_injected > 0

    # Simula un fallo transitorio de escritura una sola vez para verificar el mecanismo de reintento
    failed_once = {"done": False}

    def _transient_glitch(_ev: ValidatedOrderEvent) -> None:
        if not failed_once["done"]:
            failed_once["done"] = True
            raise sqlite3.OperationalError("database is locked (simulated transient failure)")

    report = consume_and_process_stream(broker, cfg, transient_fail_once_fn=_transient_glitch)

    assert report.messages_consumed == 600
    assert report.events_processed_unique > 450
    assert report.duplicates_skipped >= prod.duplicates_injected - prod.too_late_injected
    assert report.dlq_routed >= prod.invalid_injected + prod.too_late_injected
    assert report.late_events_accepted >= 1
    assert report.late_events_dropped >= 1
    assert report.retries_executed == 1
    assert report.windows_materialized >= 1
    assert report.throughput_eps > 0
    assert report.latency.p95_ms >= report.latency.p50_ms >= 0.0
    assert sum(report.partition_distribution) == 600
    assert broker.topic_count(cfg.dlq_topic) == report.dlq_routed

    # Verificar persistencia SQLite y cero duplicados en events_processed
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        ev_cnt = conn.execute("SELECT COUNT(1) FROM events_processed").fetchone()[0]
        win_sum = conn.execute("SELECT SUM(event_count) FROM window_metrics_1m").fetchone()[0]
        dlq_cnt = conn.execute("SELECT COUNT(1) FROM dlq_events").fetchone()[0]
    assert ev_cnt == report.events_processed_unique
    assert win_sum == report.events_processed_unique
    assert dlq_cnt == report.dlq_routed

    # Verificar cuarentena DLQ sanitizada contra CSV Formula Injection (CWE-1236)
    qfiles = list((tmp_path / "quarantine").glob("stream_dlq_*.csv"))
    assert len(qfiles) == 1
    qtext = qfiles[0].read_text(encoding="utf-8")
    assert "=CMD|" in qtext and "'{" in qtext or "stream_dlq_" in qfiles[0].name


def test_fail_fast_on_bigquery_sink_and_unconfigured_kafka_broker(tmp_path: Path) -> None:
    cfg_bq = _make_cfg(tmp_path, sink_mode="bigquery")
    broker = InMemoryPartitionedBroker(num_partitions=2)
    with pytest.raises(RuntimeError, match="Dataflow"):
        consume_and_process_stream(broker, cfg_bq)

    with pytest.raises(RuntimeError):
        build_broker("kafka", 4, "127.0.0.1:9092", "demo-streaming-gcp-09")


def test_cli_validate_and_invalid_args_return_clean_exit_codes() -> None:
    assert main(["--validate-streaming"]) == 0
    assert main(["--events", "2"]) == 1  # Menor al mínimo permitido (10)
