"""Suite red-team OWASP (A01-A05) para 09-kafka-gcp-streaming."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from streaming_pipeline.broker import InMemoryPartitionedBroker
from streaming_pipeline.config import GCPStreamingConfig, StreamingConfig
from streaming_pipeline.consumer import consume_and_process_stream
from streaming_pipeline.schema import EventValidationError, parse_and_validate_event
from streaming_pipeline.security import (
    safe_subpath,
    sanitize_csv_value,
    validate_event_size,
    validate_run_id,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("bad_seg", ["../etc", "../../secret", "dir/sub", "a:ads", "a\x00b", "UPPER"])
def test_owasp_a01_blocks_path_traversal_and_ads(tmp_path: Path, bad_seg: str) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, bad_seg)


def test_owasp_a01_blocks_unsafe_run_id() -> None:
    for bad in ("../evil", "run:ads", "a\\b", "x\x00y", "run*1"):
        with pytest.raises(ValueError):
            validate_run_id(bad)
    assert validate_run_id("run-2025_09") == "run-2025_09"


def test_owasp_a03_csv_formula_injection_unicode_and_strict_schema_identifiers() -> None:
    for payload in ("=CMD()", "  +SUM(1,2)", "\n=1+1", "\u00a0@SUM(1,2)", "-inf", "-nan", "  -5"):
        out = sanitize_csv_value(payload)
        assert isinstance(out, str) and out.startswith("'")
    assert sanitize_csv_value("-5") == "-5"
    assert sanitize_csv_value("Normal") == "Normal"

    # Contrato rechaza additionalProperties, NaN/Inf y campos SQLi en identificadores GCP
    bad_extra = json.dumps(
        {
            "event_id": "EVT-12345678",
            "event_type": "order_created",
            "order_id": "ORD-0001",
            "customer_id": "CUST-0001",
            "store_id": "STR-001",
            "region": "EUROPE",
            "currency": "USD",
            "amount": 50.0,
            "event_ts": "2025-03-01T12:00:00Z",
            "schema_version": "1.0",
            "injected_field": "evil",
        }
    ).encode("utf-8")
    with pytest.raises(EventValidationError, match="additionalProperties"):
        parse_and_validate_event(bad_extra)

    with pytest.raises(ValueError, match="GCP_PROJECT_ID"):
        GCPStreamingConfig(project_id="bad_proj; DROP TABLE x")


def test_owasp_a03_sqli_payload_in_order_notes_does_not_affect_sink(tmp_path: Path) -> None:
    cfg = StreamingConfig(
        broker_mode="memory",
        sink_mode="sqlite",
        kafka_bootstrap_servers="127.0.0.1:9092",
        main_topic="retail.orders.raw",
        dlq_topic="retail.orders.dlq",
        alerts_topic="retail.orders.alerts",
        num_partitions=2,
        window_size_seconds=60,
        allowed_lateness_seconds=120,
        max_retries=2,
        retry_backoff_ms=0,
        error_rate_alert_threshold=0.50,
        gcp=GCPStreamingConfig(),
        local_db_path=tmp_path / "sqli.db",
        quarantine_dir=tmp_path / "q",
        project_root=PROJECT_ROOT,
    )
    broker = InMemoryPartitionedBroker(num_partitions=2)
    payload = json.dumps(
        {
            "event_id": "EVT-SQLI-0001",
            "event_type": "order_created",
            "order_id": "ORD-0001",
            "customer_id": "CUST-0001",
            "store_id": "STR-001",
            "region": "EUROPE",
            "currency": "USD",
            "amount": 99.5,
            "event_ts": "2025-03-01T12:00:00Z",
            "schema_version": "1.0",
            "notes": "'); DROP TABLE events_processed; --",
        }
    ).encode("utf-8")
    broker.publish(cfg.main_topic, "STR-001", payload)
    rep = consume_and_process_stream(broker, cfg)
    assert rep.events_processed_unique == 1
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        assert conn.execute("SELECT COUNT(1) FROM events_processed").fetchone()[0] == 1


def test_owasp_a04_rejects_oversized_streaming_payload() -> None:
    with pytest.raises(ValueError, match="MAX_EVENT_BYTES"):
        validate_event_size(b"x" * 70_000, max_event_bytes=65536)


def test_owasp_a05_container_and_kafka_compose_hardening() -> None:
    cf = (PROJECT_ROOT / "Containerfile").read_text(encoding="utf-8")
    assert "USER appuser" in cf
    assert "docker.io/library/python:" in cf

    dc = (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "127.0.0.1:9092:9092" in dc
    assert "no-new-privileges:true" in dc
    assert "cap_drop:" in dc
    assert "pids_limit:" in dc
    assert ":latest" not in dc
