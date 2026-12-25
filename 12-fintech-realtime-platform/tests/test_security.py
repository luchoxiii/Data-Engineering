"""Pruebas de seguridad OWASP Top 10 y cumplimiento PCI-DSS para 12-fintech-realtime-platform."""

from __future__ import annotations

import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from fintech_platform.config import FintechConfig
from fintech_platform.pipeline import run_fintech_pipeline
from fintech_platform.schema import TransactionValidationError, dumps_json_bytes, parse_and_validate_tx
from fintech_platform.security import (
    contains_raw_pan,
    hash_token_sha256,
    redact_sensitive_for_dlq,
    safe_subpath,
    sanitize_csv_value,
    validate_run_id,
)
from fintech_platform.validator import validate_fintech_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_pci_dss_blocks_raw_pan_and_redacts_dlq_and_hashes_tokens(tmp_path: Path) -> None:
    test_pan = "-".join(["4111", "1111", "1111", "1111"])
    assert contains_raw_pan(f"card={test_pan}")
    assert not contains_raw_pan("ACC-SYN-00001 TOK-SYN00001ABCD")

    bad_pan_payload = dumps_json_bytes(
        {
            "tx_id": "TX-PCI-99999999",
            "account_id": "ACC-SYN-00001",
            "card_token": "TOK-SYN00001ABCD",
            "merchant_id": "MRC-0001",
            "merchant_category": "retail",
            "country": "US",
            "currency": "USD",
            "amount": 50.0,
            "channel": "pos",
            "event_ts": "2025-03-10T14:00:00Z",
            "schema_version": "1.0",
            "notes": f"leaked {test_pan}",
        }
    )
    with pytest.raises(TransactionValidationError, match="PCI-DSS"):
        parse_and_validate_tx(bad_pan_payload)

    redacted = redact_sensitive_for_dlq(f"acc=ACC-SYN-00012 pan={test_pan} tok=TOK-SYN00001ABCD")
    assert test_pan not in redacted
    assert "TOK-SYN00001ABCD" not in redacted
    assert "ACC-SYN-00012" not in redacted
    assert "ACC-***0012" in redacted
    assert "[REDACTED_PAN]" in redacted

    # Verificar que en SQLite y DLQ CSV no quede ningún PAN ni card_token en texto plano
    cfg = FintechConfig(
        stream_mode="memory",
        warehouse_mode="sqlite",
        kafka_bootstrap_servers="127.0.0.1:9092",
        tx_topic="fintech.transactions.raw",
        alerts_topic="fintech.fraud.alerts",
        dlq_topic="fintech.transactions.dlq",
        num_partitions=4,
        allowed_lateness_seconds=30,
        velocity_window_seconds=60,
        velocity_max_tx=4,
        high_amount_usd_threshold=5000.0,
        impossible_travel_seconds=180,
        max_event_bytes=32768,
        delta_ledger_dir=tmp_path / "delta",
        warehouse_db_path=tmp_path / "f.db",
        quarantine_dir=tmp_path / "dlq",
        project_root=PROJECT_ROOT,
    )
    run_fintech_pipeline(cfg, total_events=600, seed=42)

    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        tokens = [r[0] for r in conn.execute("SELECT card_token_sha256 FROM transactions_ledger").fetchall()]
    assert tokens
    assert all(len(t) == 64 and not t.startswith("TOK-") for t in tokens)
    assert hash_token_sha256("TOK-SYN00002ABCD") in tokens

    dlq_csv = (tmp_path / "dlq" / "fintech_dlq_latest.csv").read_text(encoding="utf-8")
    assert test_pan not in dlq_csv
    assert "TOK-SYN00" not in dlq_csv


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("=CMD()", "'=CMD()"),
        ("+SUM(1,2)", "'+SUM(1,2)"),
        ("-1+1", "'-1+1"),
        ("@HYPERLINK(\"x\")", "'@HYPERLINK(\"x\")"),
        ("\t=1", "'\t=1"),
        ("\r\n+1", "'\r\n+1"),
        ("\u00a0=1", "'\u00a0=1"),
        ("-inf", "'-inf"),
        (" -5.0", "' -5.0"),
        ("-42.50", "-42.50"),
    ],
)
def test_cwe1236_csv_formula_sanitization(raw: str, expected: str) -> None:
    assert sanitize_csv_value(raw) == expected


@pytest.mark.parametrize(
    "malicious_payload",
    [
        b"",
        b"x" * 40_000,
        b'{"amount": NaN}',
        b'{"amount": Infinity}',
        b"\xff\xfe\x00\x01",
        (b"[" * 1500) + (b"]" * 1500),
        b"[]",
        b'{"tx_id": "TX-12345678", "extra": 1}',
    ],
)
def test_cwe400_and_malicious_json_rejected(malicious_payload: bytes) -> None:
    with pytest.raises(TransactionValidationError):
        parse_and_validate_tx(malicious_payload, max_event_bytes=32768)


def test_cwe22_path_traversal_guards(tmp_path: Path) -> None:
    with pytest.raises(ValueError):
        safe_subpath(tmp_path, "..", "etc", "passwd")
    with pytest.raises(ValueError):
        validate_run_id("../evil")


def test_owasp_a05_fail_fast_cloud_modes_and_static_validator(tmp_path: Path) -> None:
    base_kw = dict(
        kafka_bootstrap_servers="127.0.0.1:9092",
        tx_topic="fintech.transactions.raw",
        alerts_topic="fintech.fraud.alerts",
        dlq_topic="fintech.transactions.dlq",
        num_partitions=4,
        allowed_lateness_seconds=30,
        velocity_window_seconds=60,
        velocity_max_tx=4,
        high_amount_usd_threshold=5000.0,
        impossible_travel_seconds=180,
        max_event_bytes=32768,
        delta_ledger_dir=tmp_path / "delta",
        warehouse_db_path=tmp_path / "f.db",
        quarantine_dir=tmp_path / "dlq",
        project_root=PROJECT_ROOT,
    )
    with pytest.raises(RuntimeError, match="STREAM_MODE='kafka'"):
        run_fintech_pipeline(FintechConfig(stream_mode="kafka", warehouse_mode="sqlite", **base_kw), total_events=50)

    with pytest.raises(RuntimeError, match="WAREHOUSE_MODE='bigquery'"):
        run_fintech_pipeline(FintechConfig(stream_mode="memory", warehouse_mode="bigquery", **base_kw), total_events=50)

    rep = validate_fintech_artifacts(PROJECT_ROOT)
    assert rep.passed, f"Controles Fintech/PCI/OWASP fallidos: {rep.errors}"
    assert "pci_dss_zero_real_pans_in_repo" in rep.checks_passed
    assert "compose_kafka_flink_hardened_owasp_a05" in rep.checks_passed


def test_config_validation_and_utc_logger(tmp_path: Path) -> None:
    import time
    from fintech_platform.logger import get_logger

    base_kw = dict(
        stream_mode="memory",
        warehouse_mode="sqlite",
        kafka_bootstrap_servers="127.0.0.1:9092",
        tx_topic="fintech.transactions.raw",
        alerts_topic="fintech.fraud.alerts",
        dlq_topic="fintech.transactions.dlq",
        num_partitions=4,
        allowed_lateness_seconds=30,
        velocity_window_seconds=60,
        velocity_max_tx=4,
        high_amount_usd_threshold=5000.0,
        impossible_travel_seconds=180,
        max_event_bytes=32768,
        delta_ledger_dir=tmp_path / "delta",
        warehouse_db_path=tmp_path / "f.db",
        quarantine_dir=tmp_path / "dlq",
        project_root=PROJECT_ROOT,
    )
    for bad_override in (
        {"impossible_travel_seconds": 0},
        {"kafka_security_protocol": "INVALID"},
        {"kafka_bootstrap_servers": "bad host;rm -rf /"},
        {"connect_timeout_ms": 100},
        {"poll_timeout_seconds": 0.0},
        {"redshift_port": 70000},
    ):
        with pytest.raises(ValueError):
            FintechConfig(**{**base_kw, **bad_override})  # type: ignore[arg-type]

    log = get_logger("fintech_platform.test_utc_check")
    fmt = log.handlers[0].formatter
    assert fmt is not None
    assert fmt.converter is time.gmtime
    assert fmt.datefmt == "%Y-%m-%dT%H:%M:%SZ"
