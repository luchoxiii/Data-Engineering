"""Pruebas funcionales, stateful, out-of-order, reprocesamiento Delta Lake y carga para Proyecto 12."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from fintech_platform.broker import InMemoryKafkaBroker
from fintech_platform.config import FintechConfig
from fintech_platform.flink_engine import process_fintech_stream, reprocess_from_delta_ledger
from fintech_platform.pipeline import main, run_fintech_pipeline
from fintech_platform.schema import dumps_json_bytes
from fintech_platform.validator import validate_fintech_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> FintechConfig:
    base = dict(
        stream_mode="memory",
        warehouse_mode="sqlite",
        kafka_bootstrap_servers="127.0.0.1:9092",
        tx_topic="fintech.transactions.raw",
        alerts_topic="fintech.fraud.alerts",
        dlq_topic="fintech.transactions.dlq",
        num_partitions=6,
        allowed_lateness_seconds=30,
        velocity_window_seconds=60,
        velocity_max_tx=4,
        high_amount_usd_threshold=5000.0,
        impossible_travel_seconds=180,
        max_event_bytes=32768,
        delta_ledger_dir=tmp_path / "delta",
        warehouse_db_path=tmp_path / "fintech.db",
        quarantine_dir=tmp_path / "dlq",
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return FintechConfig(**base)  # type: ignore[arg-type]


def test_e2e_realtime_stream_accounting_rules_and_delta_ledger(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    gen, rep = run_fintech_pipeline(cfg, total_events=2000, seed=42)

    assert gen.total_published == 2000
    assert rep.messages_consumed == 2000
    assert rep.unique_processed + rep.duplicates_skipped + rep.dlq_routed == 2000
    assert rep.duplicates_skipped > 0
    assert rep.dlq_routed > 0
    assert rep.alerts_generated > 0

    # Todas las 4 reglas antifraude deben haberse disparado en el stream
    for rule_name in ("HIGH_AMOUNT_ANOMALY", "CARD_VELOCITY_BURST", "IMPOSSIBLE_TRAVEL", "HIGH_RISK_MCC_SPIKE"):
        assert rep.alerts_by_rule.get(rule_name, 0) > 0, f"Regla no disparada: {rule_name}"

    assert rep.rule_quality.precision_pct >= 80.0
    assert rep.rule_quality.recall_pct >= 85.0
    assert (tmp_path / "delta" / "transactions_hist" / "_delta_log" / "00000000000000000000.json").exists()


def test_double_run_idempotency_and_delta_reprocessing(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    _, r1 = run_fintech_pipeline(cfg, total_events=600, seed=42)
    _, r2 = run_fintech_pipeline(cfg, total_events=600, seed=42)

    assert r2.unique_processed == 0
    assert r2.alerts_generated == 0
    assert r1.delta_version == r2.delta_version

    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        ledger_cnt = conn.execute("SELECT COUNT(*) FROM transactions_ledger").fetchone()[0]
        alerts_cnt = conn.execute("SELECT COUNT(*) FROM fraud_alerts").fetchone()[0]
    assert ledger_cnt == r1.unique_processed
    assert alerts_cnt == r1.alerts_generated

    # Re-procesamiento desde Delta Lake con umbral más estricto sin duplicar ledger ni alertas
    stricter_cfg = _make_cfg(tmp_path, high_amount_usd_threshold=1500.0)
    reproc = reprocess_from_delta_ledger(stricter_cfg)
    assert reproc.transactions_replayed == ledger_cnt
    assert reproc.serving_ledger_count == ledger_cnt
    assert reproc.serving_alerts_count == reproc.alerts_recomputed
    assert reproc.alerts_recomputed >= alerts_cnt


def test_duplicate_replays_never_trigger_false_velocity_burst(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    broker = InMemoryKafkaBroker(num_partitions=4)
    ev = dumps_json_bytes(
        {
            "tx_id": "TX-DUP-00000001",
            "account_id": "ACC-SYN-00001",
            "card_token": "TOK-SYN00001ABCD",
            "merchant_id": "MRC-0001",
            "merchant_category": "grocery",
            "country": "US",
            "currency": "USD",
            "amount": 25.0,
            "channel": "pos",
            "event_ts": "2025-03-10T14:00:00.000000Z",
            "schema_version": "1.0",
        }
    )
    for _ in range(6):
        broker.publish(cfg.tx_topic, "ACC-SYN-00001", ev)

    rep = process_fintech_stream(broker, cfg)
    assert rep.unique_processed == 1
    assert rep.duplicates_skipped == 5
    assert rep.alerts_generated == 0


def test_out_of_order_watermark_accepts_within_window_and_drops_beyond(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, allowed_lateness_seconds=30)
    broker = InMemoryKafkaBroker(num_partitions=1)
    events = [
        ("TX-WM-000001", "2025-03-10T14:05:00.000000Z"),  # avanza watermark a 14:05:00
        ("TX-WM-000002", "2025-03-10T14:04:40.000000Z"),  # lag=20s <= 30s -> aceptado (is_late=1)
        ("TX-WM-000003", "2025-03-10T14:03:00.000000Z"),  # lag=120s > 30s -> DLQ (late_dropped)
    ]
    for tid, ts in events:
        payload = dumps_json_bytes(
            {
                "tx_id": tid,
                "account_id": "ACC-SYN-00002",
                "card_token": "TOK-SYN00002ABCD",
                "merchant_id": "MRC-0002",
                "merchant_category": "grocery",
                "country": "US",
                "currency": "USD",
                "amount": 30.0,
                "channel": "pos",
                "event_ts": ts,
                "schema_version": "1.0",
            }
        )
        broker.publish(cfg.tx_topic, "ACC-SYN-00002", payload)

    rep = process_fintech_stream(broker, cfg)
    assert rep.unique_processed == 2
    assert rep.late_accepted == 1
    assert rep.late_dropped == 1
    assert rep.dlq_routed == 1


def test_load_benchmark_5000_events_low_latency(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    _, rep = run_fintech_pipeline(cfg, total_events=5000, seed=99)
    assert rep.messages_consumed == 5000
    assert rep.throughput_eps > 500.0
    assert rep.latency.p95_ms < 5.0


def test_validator_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    val = validate_fintech_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores en validador Fintech: {val.errors}"

    monkeypatch.setenv("STREAM_MODE", "memory")
    monkeypatch.setenv("WAREHOUSE_MODE", "sqlite")
    monkeypatch.setenv("DELTA_LEDGER_DIR", str(tmp_path / "delta"))
    monkeypatch.setenv("WAREHOUSE_DB_PATH", str(tmp_path / "f.db"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "dlq"))

    assert main(["--validate-fintech"]) == 0
    capsys.readouterr()

    assert main(["--events", "400", "--json-summary"]) == 0
    out = capsys.readouterr().out
    data = json.loads(out[out.find("{") :])
    assert data["flink_engine"]["messages_consumed"] == 400

    assert main(["--reprocess", "--json-summary"]) == 0
    out2 = capsys.readouterr().out
    rep2 = json.loads(out2[out2.find("{") :])
    assert rep2["transactions_replayed"] == data["flink_engine"]["unique_processed"]


def test_delta_schema_string_and_reprocess_updates_ledger_consistency(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_fintech_pipeline(cfg, total_events=400, seed=42)

    # 1. Delta _delta_log versión 0 debe incluir schemaString obligatorio del protocolo Delta Lake
    dlog0 = tmp_path / "delta" / "transactions_hist" / "_delta_log" / "00000000000000000000.json"
    actions = [json.loads(ln) for ln in dlog0.read_text(encoding="utf-8").splitlines() if ln.strip()]
    meta = [a["metaData"] for a in actions if "metaData" in a][0]
    schema_obj = json.loads(meta["schemaString"])
    field_names = {f["name"] for f in schema_obj["fields"]}
    assert {"tx_id", "account_id", "card_token_sha256", "amount_usd", "risk_score"}.issubset(field_names)

    # 2. Tras reprocesar con umbral más estricto, transactions_ledger.is_flagged_fraud debe coincidir con fraud_alerts
    stricter = _make_cfg(tmp_path, high_amount_usd_threshold=1200.0)
    reproc = reprocess_from_delta_ledger(stricter)
    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        flagged_in_ledger = conn.execute("SELECT COUNT(*) FROM transactions_ledger WHERE is_flagged_fraud = 1").fetchone()[0]
        alerts_cnt = conn.execute("SELECT COUNT(*) FROM fraud_alerts").fetchone()[0]
    assert flagged_in_ledger == alerts_cnt == reproc.alerts_recomputed


def test_real_kafka_broker_bigquery_redshift_sinks_and_rust_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    import fintech_platform.broker as broker_mod
    import fintech_platform.schema as schema_mod
    import fintech_platform.security as sec_mod

    produced: list[tuple[str, bytes, bytes]] = []
    committed = {"n": 0}
    closed = {"n": 0}

    class _FakeMsg:
        def __init__(self, topic: str, key: bytes, value: bytes) -> None:
            self._t, self._k, self._v = topic, key, value

        def error(self):
            return None

        def topic(self) -> str:
            return self._t

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return 0

        def key(self) -> bytes:
            return self._k

        def value(self) -> bytes:
            return self._v

    class _FakeProducer:
        def __init__(self, conf: dict) -> None:
            assert conf["acks"] == "all" and conf["enable.idempotence"] is True

        def list_topics(self, timeout: float = 5.0):
            return {"topics": {}}

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
            produced.append((topic, key, value))
            if on_delivery is not None:
                on_delivery(None, None)

        def poll(self, timeout: float = 0) -> None:
            return None

        def flush(self, timeout: float = 10.0) -> int:
            return 0

    class _FakeConsumer:
        def __init__(self, conf: dict) -> None:
            assert conf["enable.auto.commit"] is False
            self._drained = False
            self._topics: set[str] = set()

        def subscribe(self, topics: list[str]) -> None:
            self._topics = set(topics)

        def consume(self, num_messages: int = 250, timeout: float = 1.0):
            if self._drained:
                return []
            self._drained = True
            return [_FakeMsg(t, k, v) for t, k, v in produced if t in self._topics]

        def commit(self, asynchronous: bool = False) -> None:
            committed["n"] += 1

        def close(self) -> None:
            closed["n"] += 1

    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = _FakeProducer  # type: ignore[attr-defined]
    fake_ck.Consumer = _FakeConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)

    bq_inserts: list[tuple[str, int]] = []

    class _FakeBQClient:
        def __init__(self, project: str, location: str) -> None:
            self.project, self.location = project, location

        def insert_rows_json(self, table: str, rows: list, row_ids=None):
            bq_inserts.append((table, len(rows)))
            return []

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_bq = types.ModuleType("google.cloud.bigquery")
    fake_bq.Client = _FakeBQClient  # type: ignore[attr-defined]
    fake_cloud.bigquery = fake_bq  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", fake_bq)

    cfg_cloud = _make_cfg(tmp_path / "bq", stream_mode="kafka", warehouse_mode="bigquery")
    gen, rep = run_fintech_pipeline(cfg_cloud, total_events=60, seed=7)
    assert gen.total_published == 60
    assert rep.unique_processed > 0
    assert committed["n"] >= 1 and closed["n"] == 1
    assert any("fintech_transactions_hist" in t and n == rep.unique_processed for t, n in bq_inserts)

    # Verificar paridad Rust vs fallback Python puro
    rs_hash = sec_mod.hash_token_sha256("TOK-SYN00001ABCD")
    rs_csv = sec_mod.sanitize_csv_values_batch(["=CMD()", "-12.5", "ok"])
    rs_part = broker_mod.InMemoryKafkaBroker(num_partitions=6)._partition("ACC-SYN-00001")

    monkeypatch.setattr(sec_mod, "_hash_sha256_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_value_rs", None)
    monkeypatch.setattr(broker_mod, "_crc32_partition_rs", None)
    monkeypatch.setattr(schema_mod, "_orjson", None)

    assert sec_mod.hash_token_sha256("TOK-SYN00001ABCD") == rs_hash
    assert sec_mod.sanitize_csv_values_batch(["=CMD()", "-12.5", "ok"]) == rs_csv
    assert broker_mod.InMemoryKafkaBroker(num_partitions=6)._partition("ACC-SYN-00001") == rs_part
    assert schema_mod.dumps_json_bytes({"tx_id": "TX-1"}) == b'{"tx_id": "TX-1"}'


def test_kafka_backpressure_rebalance_post_commit_bigquery_chunking_and_redshift_upsert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types

    # 1. Kafka: BufferError backpressure + rebalanceo inicial + commit POST-persistencia + chunking BigQuery <=500
    produced: list[tuple[str, bytes, bytes]] = []
    timeline: list[str] = []
    bq_chunks: list[tuple[str, int]] = []
    buffer_failed_once = {"done": False}

    class _FakeMsg:
        def __init__(self, topic: str, key: bytes, value: bytes) -> None:
            self._t, self._k, self._v = topic, key, value

        def error(self):
            return None

        def topic(self) -> str:
            return self._t

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return 0

        def key(self) -> bytes:
            return self._k

        def value(self) -> bytes:
            return self._v

    class _FakeProducer:
        def __init__(self, _conf: dict) -> None:
            pass

        def list_topics(self, timeout: float = 5.0):
            return {"topics": {}}

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
            if not buffer_failed_once["done"]:
                buffer_failed_once["done"] = True
                raise BufferError("Local: Queue full")
            produced.append((topic, key, value))
            if on_delivery is not None:
                on_delivery(None, None)

        def poll(self, timeout: float = 0) -> None:
            return None

        def flush(self, timeout: float = 10.0) -> int:
            return 0

    class _FakeRebalancingConsumer:
        def __init__(self, _conf: dict) -> None:
            self._calls = 0
            self._idx = 0
            self._topics: set[str] = set()

        def subscribe(self, topics: list[str]) -> None:
            self._topics = set(topics)

        def assignment(self):
            return [] if self._calls <= 1 else ["p0"]

        def consume(self, num_messages: int = 250, timeout: float = 1.0):
            self._calls += 1
            if self._calls == 1:
                return []  # Simula rebalanceo inicial antes de recibir particiones
            topic_msgs = [(t, k, v) for t, k, v in produced if t in self._topics]
            if self._idx >= len(topic_msgs):
                return []
            slice_msgs = topic_msgs[self._idx : self._idx + num_messages]
            self._idx += len(slice_msgs)
            return [_FakeMsg(t, k, v) for t, k, v in slice_msgs]

        def commit(self, asynchronous: bool = False) -> None:
            timeline.append("kafka_commit")

        def close(self) -> None:
            return None

    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = _FakeProducer  # type: ignore[attr-defined]
    fake_ck.Consumer = _FakeRebalancingConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)

    class _FakeBQClient:
        def __init__(self, project: str, location: str) -> None:
            self.project, self.location = project, location

        def insert_rows_json(self, table: str, rows: list, row_ids=None):
            assert len(rows) <= 500
            assert row_ids is not None and len(row_ids) == len(rows)
            assert isinstance(rows[0]["amount_usd"], str)
            bq_chunks.append((table, len(rows)))
            if "bq_insert" not in timeline:
                timeline.append("bq_insert")
            return []

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_bq = types.ModuleType("google.cloud.bigquery")
    fake_bq.Client = _FakeBQClient  # type: ignore[attr-defined]
    fake_cloud.bigquery = fake_bq  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", fake_bq)

    cfg_bq = _make_cfg(tmp_path / "bq_big", stream_mode="kafka", warehouse_mode="bigquery")
    _, rep_bq = run_fintech_pipeline(cfg_bq, total_events=650, seed=11)
    assert rep_bq.unique_processed > 500
    hist_calls = [n for tbl, n in bq_chunks if "fintech_transactions_hist" in tbl]
    assert len(hist_calls) >= 2 and sum(hist_calls) == rep_bq.unique_processed
    assert timeline == ["bq_insert", "kafka_commit"]

    # 2. Redshift: upsert idempotente vía TEMP TABLE + DELETE USING + INSERT + SET statement_timeout (TLS require)
    rs_sql_log: list[str] = []
    rs_connect_kwargs: list[dict] = []

    class _FakeRedshiftCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def execute(self, sql: str, params=None) -> None:
            rs_sql_log.append(" ".join(sql.split()))

        def executemany(self, sql: str, seq) -> None:
            rs_sql_log.append(f"EXECUTEMANY({len(list(seq))}): " + " ".join(sql.split())[:60])

    class _FakeRedshiftConn:
        def cursor(self):
            return _FakeRedshiftCursor()

        def commit(self) -> None:
            rs_sql_log.append("COMMIT")

        def close(self) -> None:
            return None

    fake_psycopg = types.ModuleType("psycopg")

    def _fake_pg_connect(**kwargs):
        rs_connect_kwargs.append(dict(kwargs))
        return _FakeRedshiftConn()

    fake_psycopg.connect = _fake_pg_connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)

    cfg_rs = _make_cfg(
        tmp_path / "rs",
        stream_mode="memory",
        warehouse_mode="redshift",
        redshift_host="fintech.cluster.us-east-1.redshift.amazonaws.com",
        redshift_user="fintech_etl",
        redshift_password="strong_test_secret_value",
    )
    _, rep_rs = run_fintech_pipeline(cfg_rs, total_events=120, seed=19)
    assert rep_rs.unique_processed > 0
    assert rs_connect_kwargs[-1]["sslmode"] == "require"
    assert "options" not in rs_connect_kwargs[-1]
    assert "SET statement_timeout TO 60000" in rs_sql_log
    assert any("CREATE TEMP TABLE tmp_tx_stage" in s for s in rs_sql_log)
    assert any("DELETE FROM fintech_realtime.fintech_transactions_hist USING tmp_tx_stage" in s for s in rs_sql_log)
    assert any("INSERT INTO fintech_realtime.fintech_transactions_hist SELECT * FROM tmp_tx_stage" in s for s in rs_sql_log)
    assert any("CREATE TEMP TABLE tmp_alerts_stage" in s for s in rs_sql_log)

    # Reprocess en modo Redshift también resincroniza alertas/ledger de forma idempotente (DELETE completo antes de recargar)
    prev_len = len(rs_sql_log)
    reproc_rs = reprocess_from_delta_ledger(cfg_rs)
    assert reproc_rs.transactions_replayed == rep_rs.unique_processed
    new_rs_cmds = rs_sql_log[prev_len:]
    assert "DELETE FROM fintech_realtime.fintech_fraud_alerts" in new_rs_cmds


def test_cross_batch_stateful_fraud_and_late_duplicate_not_dlq(tmp_path: Path) -> None:
    """Verifica hidratación stateful multi-lote (IMPOSSIBLE_TRAVEL + VELOCITY) y deduplicación previa a watermark."""
    cfg = _make_cfg(tmp_path, allowed_lateness_seconds=30, velocity_window_seconds=60, velocity_max_tx=4)

    def _ev(tx_id: str, country: str, ts: str, amount: float = 40.0) -> bytes:
        return dumps_json_bytes(
            {
                "tx_id": tx_id,
                "account_id": "ACC-SYN-00077",
                "card_token": "TOK-SYN00077ABCD",
                "merchant_id": "MRC-0077",
                "merchant_category": "grocery",
                "country": country,
                "currency": "USD",
                "amount": amount,
                "channel": "pos",
                "event_ts": ts,
                "schema_version": "1.0",
            }
        )

    # Lote 1: 3 transacciones normales en US dentro de 20s
    b1 = InMemoryKafkaBroker(num_partitions=1)
    b1.publish(cfg.tx_topic, "ACC-SYN-00077", _ev("TX-CROSS-0001", "US", "2025-03-10T15:00:00.000000Z"))
    b1.publish(cfg.tx_topic, "ACC-SYN-00077", _ev("TX-CROSS-0002", "US", "2025-03-10T15:00:10.000000Z"))
    b1.publish(cfg.tx_topic, "ACC-SYN-00077", _ev("TX-CROSS-0003", "US", "2025-03-10T15:00:20.000000Z"))
    r1 = process_fintech_stream(b1, cfg)
    assert r1.unique_processed == 3
    assert r1.alerts_generated == 0

    # Lote 2: 4ª tx en JP 15s después (debe disparar AMBAS reglas gracias a hidratación multi-lote)
    # + un reintento tardío duplicado de TX-CROSS-0001 (debe ir a duplicates_skipped, NO a DLQ)
    b2 = InMemoryKafkaBroker(num_partitions=1)
    b2.publish(cfg.tx_topic, "ACC-SYN-00077", _ev("TX-CROSS-0004", "JP", "2025-03-10T15:00:35.000000Z"))
    b2.publish(cfg.tx_topic, "ACC-SYN-00077", _ev("TX-CROSS-0001", "US", "2025-03-10T15:00:00.000000Z"))
    r2 = process_fintech_stream(b2, cfg)
    assert r2.unique_processed == 1
    assert r2.duplicates_skipped == 1
    assert r2.dlq_routed == 0
    assert r2.late_dropped == 0
    assert r2.alerts_by_rule.get("IMPOSSIBLE_TRAVEL") == 1
    assert r2.alerts_by_rule.get("CARD_VELOCITY_BURST") == 1


def test_reprocess_bigquery_write_truncate_and_post_consumer_kafka_flush(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types

    # 1. Reprocess en BigQuery usa load_table_from_json con WRITE_TRUNCATE para no dejar alertas obsoletas
    cfg_seed = _make_cfg(tmp_path / "bq_reproc")
    run_fintech_pipeline(cfg_seed, total_events=120, seed=42)

    bq_load_calls: list[tuple[str, int, str]] = []

    class _FakeLoadJob:
        def result(self) -> None:
            return None

    class _FakeLoadJobConfig:
        def __init__(self, write_disposition: str = "WRITE_APPEND") -> None:
            self.write_disposition = write_disposition

    class _FakeBQClient:
        def __init__(self, project: str, location: str) -> None:
            self.project, self.location = project, location

        def insert_rows_json(self, table: str, rows: list, row_ids=None):
            return []

        def load_table_from_json(self, rows: list, table: str, job_config=None):
            bq_load_calls.append((table, len(rows), getattr(job_config, "write_disposition", "")))
            return _FakeLoadJob()

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_bq = types.ModuleType("google.cloud.bigquery")
    fake_bq.Client = _FakeBQClient  # type: ignore[attr-defined]
    fake_bq.LoadJobConfig = _FakeLoadJobConfig  # type: ignore[attr-defined]
    fake_cloud.bigquery = fake_bq  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", fake_bq)

    cfg_bq_reproc = _make_cfg(tmp_path / "bq_reproc", warehouse_mode="bigquery", high_amount_usd_threshold=8000.0)
    rep_bq = reprocess_from_delta_ledger(cfg_bq_reproc)
    assert rep_bq.transactions_replayed > 0
    assert any("fintech_transactions_hist" in tbl and disp == "WRITE_TRUNCATE" for tbl, _n, disp in bq_load_calls)
    assert any("fintech_fraud_alerts" in tbl and disp == "WRITE_TRUNCATE" for tbl, _n, disp in bq_load_calls)

    # 1b. Disaster Recovery: reprocesar Delta sobre una base SQLite NUEVA/vacía debe restaurar todo transactions_ledger
    dr_db = tmp_path / "bq_reproc" / "disaster_recovery_new.db"
    cfg_dr = _make_cfg(tmp_path / "bq_reproc", warehouse_mode="sqlite", warehouse_db_path=dr_db)
    rep_dr = reprocess_from_delta_ledger(cfg_dr)
    assert rep_dr.transactions_replayed > 0
    assert rep_dr.serving_ledger_count == rep_dr.transactions_replayed
    assert rep_dr.serving_alerts_count == rep_dr.alerts_recomputed

    # 1c. Kafka SASL_SSL sin credenciales debe fallar en validación fail-fast
    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = object  # type: ignore[attr-defined]
    fake_ck.Consumer = object  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)
    from fintech_platform.broker import ConfluentKafkaBroker

    with pytest.raises(ValueError, match="KAFKA_SASL_MECHANISM"):
        ConfluentKafkaBroker("127.0.0.1:9092", security_protocol="SASL_SSL")

    # 2. run_fintech_pipeline debe llamar broker.flush() DESPUÉS de process_fintech_stream (alertas/DLQ)
    import fintech_platform.pipeline as pipe_mod

    flush_calls = {"n": 0}

    class _TrackingBroker(InMemoryKafkaBroker):
        def flush(self, timeout_seconds: float = 10.0) -> None:
            flush_calls["n"] += 1

    monkeypatch.setattr(pipe_mod, "build_broker", lambda *_a, **_kw: _TrackingBroker(num_partitions=4))
    run_fintech_pipeline(_make_cfg(tmp_path / "flush_check"), total_events=60, seed=5)
    assert flush_calls["n"] >= 2


def test_pyflink_sql_splitter_and_bootstrap_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util
    import sys
    import types

    pyflink_path = PROJECT_ROOT / "flink" / "pyflink_job.py"
    spec = importlib.util.spec_from_file_location("pyflink_job_mod", pyflink_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    # Comentarios con `;` no deben partir sentencias SQL
    stmts = mod.split_sql_statements("-- comentario con ; peligroso\nCREATE TABLE a (id INT);\n-- otro ;\nSELECT 1;")
    assert stmts == ["CREATE TABLE a (id INT)", "SELECT 1"]

    # Fake PyFlink para verificar RocksDB, EXACTLY_ONCE y bloqueo CWE-20 en KAFKA_BOOTSTRAP_SERVERS
    executed: list[str] = []
    cfg_set: dict[str, str] = {}

    class _FakeCkptCfg:
        def set_min_pause_between_checkpoints(self, _ms: int) -> None:
            return None

        def set_checkpoint_timeout(self, _ms: int) -> None:
            return None

    class _FakeEnv:
        def enable_checkpointing(self, _ms: int, _mode: object) -> None:
            return None

        def get_checkpoint_config(self) -> _FakeCkptCfg:
            return _FakeCkptCfg()

    class _FakeTblCfg:
        def set(self, k: str, v: str) -> None:
            cfg_set[k] = v

    class _FakeTableEnv:
        def get_config(self) -> _FakeTblCfg:
            return _FakeTblCfg()

        def execute_sql(self, sql: str) -> str:
            executed.append(sql)
            return "OK"

    fake_pf = types.ModuleType("pyflink")
    fake_ds = types.ModuleType("pyflink.datastream")
    fake_tbl = types.ModuleType("pyflink.table")
    fake_ds.CheckpointingMode = types.SimpleNamespace(EXACTLY_ONCE="EXACTLY_ONCE")  # type: ignore[attr-defined]
    fake_ds.StreamExecutionEnvironment = types.SimpleNamespace(get_execution_environment=lambda: _FakeEnv())  # type: ignore[attr-defined]
    fake_tbl.StreamTableEnvironment = types.SimpleNamespace(create=lambda _env: _FakeTableEnv())  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "pyflink", fake_pf)
    monkeypatch.setitem(sys.modules, "pyflink.datastream", fake_ds)
    monkeypatch.setitem(sys.modules, "pyflink.table", fake_tbl)

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    mod.build_and_submit_pyflink_job()
    assert cfg_set.get("state.backend.type") == "rocksdb"
    assert cfg_set.get("table.exec.state.ttl") == "24 h"
    assert len(executed) == 7
    assert any("ISO-8601" in s for s in executed)

    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092'; DROP TABLE x;--")
    with pytest.raises(ValueError, match="CWE-20"):
        mod.build_and_submit_pyflink_job()


def test_audit_fixes_event_time_travel_outbox_continuous_incremental_and_runtime(tmp_path: Path) -> None:
    import threading
    from fintech_platform.flink_engine import flush_alert_outbox

    # 1. Equivalencia event-time ante llegadas desordenadas: US@t0, US@t2, MX@t1 -> 2 alertas en vivo == 2 tras reprocesar
    cfg = _make_cfg(tmp_path / "ooo", allowed_lateness_seconds=120, impossible_travel_seconds=180)
    broker = InMemoryKafkaBroker(num_partitions=1)
    events = [
        ("TX-TRV-000001", "US", "2025-03-10T14:00:00.000000Z"),
        ("TX-TRV-000003", "US", "2025-03-10T14:01:00.000000Z"),  # llega antes que MX@t1
        ("TX-TRV-000002", "MX", "2025-03-10T14:00:30.000000Z"),  # tardío entre los dos US
    ]
    for tid, cty, ts in events:
        broker.publish(
            cfg.tx_topic,
            "ACC-SYN-00091",
            dumps_json_bytes(
                {
                    "tx_id": tid,
                    "account_id": "ACC-SYN-00091",
                    "card_token": "TOK-SYN00091ABCD",
                    "merchant_id": "MRC-0001",
                    "merchant_category": "grocery",
                    "country": cty,
                    "currency": "USD",
                    "amount": 50.0,
                    "channel": "pos",
                    "event_ts": ts,
                    "schema_version": "1.0",
                }
            ),
        )
    live_rep = process_fintech_stream(broker, cfg)
    assert live_rep.alerts_generated == 2
    assert live_rep.outbox_published == 2
    assert live_rep.engine_runtime == "python_local_simulator"

    reproc = reprocess_from_delta_ledger(cfg)
    assert reproc.alerts_recomputed == live_rep.alerts_generated == 2
    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        live_alert_ids = {r[0] for r in conn.execute("SELECT tx_id FROM fraud_alerts").fetchall()}
        outbox_statuses = {r[0] for r in conn.execute("SELECT status FROM alert_outbox").fetchall()}
    assert live_alert_ids == {"TX-TRV-000002", "TX-TRV-000003"}
    assert outbox_statuses == {"PUBLISHED"}

    # 2. Outbox garantiza que alertas no se publican antes de confirmar SQLite y son idempotentes en re-flush
    assert flush_alert_outbox(cfg.warehouse_db_path, broker) == 0

    # 3. Modo continuo con tolerancia a polls vacíos y cancelación explícita por stop_event
    cfg_cont = _make_cfg(tmp_path / "cont")
    cont_broker = InMemoryKafkaBroker(num_partitions=1)
    stop_ev = threading.Event()
    calls = {"n": 0}
    orig_poll = cont_broker.poll

    def _poll_with_idle(topic: str, max_messages: int = 250):
        calls["n"] += 1
        if calls["n"] == 1:
            return []  # primer poll vacío (simula timeout de Kafka sin cerrar servicio)
        if calls["n"] == 2:
            cont_broker.publish(
                cfg_cont.tx_topic,
                "ACC-SYN-00092",
                dumps_json_bytes(
                    {
                        "tx_id": "TX-CNT-000001",
                        "account_id": "ACC-SYN-00092",
                        "card_token": "TOK-SYN00092ABCD",
                        "merchant_id": "MRC-0001",
                        "merchant_category": "grocery",
                        "country": "US",
                        "currency": "USD",
                        "amount": 40.0,
                        "channel": "pos",
                        "event_ts": "2025-03-10T15:00:00.000000Z",
                        "schema_version": "1.0",
                    }
                ),
            )
            return orig_poll(topic, max_messages=max_messages)
        stop_ev.set()
        return []

    cont_broker.poll = _poll_with_idle  # type: ignore[method-assign]
    cont_rep = process_fintech_stream(cont_broker, cfg_cont, continuous=True, idle_sleep_seconds=0.001, stop_event=stop_ev)
    assert cont_rep.unique_processed == 1
    assert cont_rep.idle_polls_observed >= 1

    # 4. Delta incremental multi-lote: segundo lote agrega parte nueva sin re-escribir todo y replay lee ambos
    b2 = InMemoryKafkaBroker(num_partitions=1)
    b2.publish(
        cfg.tx_topic,
        "ACC-SYN-00093",
        dumps_json_bytes(
            {
                "tx_id": "TX-TRV-000004",
                "account_id": "ACC-SYN-00093",
                "card_token": "TOK-SYN00093ABCD",
                "merchant_id": "MRC-0001",
                "merchant_category": "grocery",
                "country": "US",
                "currency": "USD",
                "amount": 60.0,
                "channel": "pos",
                "event_ts": "2025-03-10T14:02:00.000000Z",
                "schema_version": "1.0",
            }
        ),
    )
    rep2 = process_fintech_stream(b2, cfg)
    assert rep2.delta_version == live_rep.delta_version + 1
    reproc2 = reprocess_from_delta_ledger(cfg)
    assert reproc2.transactions_replayed == 4

    # 5. Separación de alcance: engine_runtime='flink_cluster' falla explícitamente (fail-closed)
    with pytest.raises(RuntimeError, match="flink_cluster"):
        run_fintech_pipeline(cfg, total_events=20, engine_runtime="flink_cluster")


def test_audit_round2_subcent_unlabeled_stdlib_overflow_and_full_replace_restore(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import fintech_platform.schema as schema_mod
    from fintech_platform.schema import TransactionValidationError, parse_and_validate_tx

    base_tx = {
        "tx_id": "TX-R2-000001",
        "account_id": "ACC-SYN-00088",
        "card_token": "TOK-SYN00088ABCD",
        "merchant_id": "MRC-0001",
        "merchant_category": "grocery",
        "country": "GB",
        "currency": "GBP",
        "amount": 0.001,
        "channel": "pos",
        "event_ts": "2025-03-10T14:00:00.000000Z",
        "schema_version": "1.0",
    }

    # 1. Importes subcentavo (0.001 GBP y 0.004 GBP) rechazados con TransactionValidationError
    for tiny in (0.001, 0.004):
        with pytest.raises(TransactionValidationError, match="sub-unidad"):
            parse_and_validate_tx(dumps_json_bytes({**base_tx, "amount": tiny}))

    # 2. Etiqueta ausente se clasifica como 'unknown' y NO contamina precision/recall (tp/fp/fn/tn)
    valid_unlabeled = parse_and_validate_tx(dumps_json_bytes({**base_tx, "amount": 25.50}))
    assert valid_unlabeled.synthetic_label == "unknown"

    cfg = _make_cfg(tmp_path / "unlabeled")
    broker = InMemoryKafkaBroker(num_partitions=1)
    broker.publish(cfg.tx_topic, "ACC-SYN-00088", dumps_json_bytes({**base_tx, "amount": 25.50}))
    rep = process_fintech_stream(broker, cfg)
    assert rep.unique_processed == 1
    assert rep.rule_quality.unlabeled_count == 1
    assert (rep.rule_quality.true_positives, rep.rule_quality.false_positives, rep.rule_quality.false_negatives, rep.rule_quality.true_negatives) == (0, 0, 0, 0)

    # 3. Entero de 401 dígitos en lector stdlib JSON -> TransactionValidationError (nunca OverflowError)
    huge_payload = (
        '{"tx_id":"TX-R2-000002","account_id":"ACC-SYN-00088","card_token":"TOK-SYN00088ABCD",'
        '"merchant_id":"MRC-0001","merchant_category":"grocery","country":"US","currency":"USD",'
        f'"amount":{"9" * 401},"channel":"pos","event_ts":"2025-03-10T14:00:00.000000Z","schema_version":"1.0"}}'
    ).encode("utf-8")
    with monkeypatch.context() as mp:
        mp.setattr(schema_mod, "_orjson", None)
        with pytest.raises(TransactionValidationError):
            parse_and_validate_tx(huge_payload)

    # 4. Restauración full_replace sobre base con transacciones extras elimina huérfanos y cuadra exacto con snapshot
    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        conn.execute(
            """
            INSERT INTO transactions_ledger (
                tx_id, account_id, card_token_sha256, merchant_id, merchant_category,
                country, currency, amount_orig, amount_usd, channel, event_ts,
                is_late, risk_score, is_flagged_fraud, triggered_rules, synthetic_label,
                partition_id, offset_id, ingested_utc
            ) VALUES (
                'TX-ORPHAN-9999', 'ACC-SYN-00088', 'abc', 'MRC-0001', 'grocery',
                'US', 'USD', 10.0, 10.0, 'pos', '2025-03-10T15:00:00Z',
                0, 0, 0, '', 'unknown', 0, 0, '2025-03-10T15:00:00Z'
            )
            """
        )
        conn.commit()
    reproc = reprocess_from_delta_ledger(cfg, restore_mode="full_replace")
    assert reproc.serving_ledger_count == 1
    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        ids = [r[0] for r in conn.execute("SELECT tx_id FROM transactions_ledger").fetchall()]
    assert ids == ["TX-R2-000001"]


def test_audit_round3_event_time_retraction_retroactive_velocity_and_historical_mean(
    tmp_path: Path,
) -> None:
    def _mk_ev(tx_id: str, acc: str, country: str, amount: float, ts: str) -> bytes:
        return dumps_json_bytes(
            {
                "tx_id": tx_id,
                "account_id": acc,
                "card_token": "TOK-SYN00077ABCD",
                "merchant_id": "MRC-0001",
                "merchant_category": "grocery",
                "country": country,
                "currency": "USD",
                "amount": amount,
                "channel": "pos",
                "event_ts": ts,
                "schema_version": "1.0",
            }
        )

    # 1. Retiro retroactivo de IMPOSSIBLE_TRAVEL: A=US@t0, B=AR@t2, C=AR@t1 (llega A,B,C) -> solo C mantiene viaje, B se limpia!
    cfg1 = _make_cfg(tmp_path / "retract", allowed_lateness_seconds=120, impossible_travel_seconds=180)
    b1 = InMemoryKafkaBroker(num_partitions=1)
    b1.publish(cfg1.tx_topic, "ACC-SYN-00071", _mk_ev("TX-RET-000001", "ACC-SYN-00071", "US", 20.0, "2025-03-10T14:00:00.000000Z"))
    b1.publish(cfg1.tx_topic, "ACC-SYN-00071", _mk_ev("TX-RET-000003", "ACC-SYN-00071", "AR", 20.0, "2025-03-10T14:01:00.000000Z"))
    b1.publish(cfg1.tx_topic, "ACC-SYN-00071", _mk_ev("TX-RET-000002", "ACC-SYN-00071", "AR", 20.0, "2025-03-10T14:00:30.000000Z"))
    r1 = process_fintech_stream(b1, cfg1)
    assert r1.alerts_generated == 1
    with closing(sqlite3.connect(cfg1.warehouse_db_path)) as conn:
        live_alerts_1 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_1 == [("TX-RET-000002", "IMPOSSIBLE_TRAVEL")]
    rep1 = reprocess_from_delta_ledger(cfg1)
    assert rep1.alerts_recomputed == 1
    with closing(sqlite3.connect(cfg1.warehouse_db_path)) as conn:
        reproc_alerts_1 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_1 == reproc_alerts_1

    # 2. Ventana de velocidad con corrección retroactiva: umbral=4, llega el primero temporal al final -> el 4to dispara velocidad
    cfg2 = _make_cfg(tmp_path / "vel", allowed_lateness_seconds=120, velocity_window_seconds=60, velocity_max_tx=4)
    b2 = InMemoryKafkaBroker(num_partitions=1)
    b2.publish(cfg2.tx_topic, "ACC-SYN-00072", _mk_ev("TX-VEL-000002", "ACC-SYN-00072", "US", 20.0, "2025-03-10T14:00:10.000000Z"))
    b2.publish(cfg2.tx_topic, "ACC-SYN-00072", _mk_ev("TX-VEL-000003", "ACC-SYN-00072", "US", 20.0, "2025-03-10T14:00:20.000000Z"))
    b2.publish(cfg2.tx_topic, "ACC-SYN-00072", _mk_ev("TX-VEL-000004", "ACC-SYN-00072", "US", 20.0, "2025-03-10T14:00:30.000000Z"))
    b2.publish(cfg2.tx_topic, "ACC-SYN-00072", _mk_ev("TX-VEL-000001", "ACC-SYN-00072", "US", 20.0, "2025-03-10T14:00:00.000000Z"))
    r2 = process_fintech_stream(b2, cfg2)
    assert r2.alerts_generated == 1
    with closing(sqlite3.connect(cfg2.warehouse_db_path)) as conn:
        live_alerts_2 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_2 == [("TX-VEL-000004", "CARD_VELOCITY_BURST")]
    reprocess_from_delta_ledger(cfg2)
    with closing(sqlite3.connect(cfg2.warehouse_db_path)) as conn:
        reproc_alerts_2 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_2 == reproc_alerts_2

    # 3. Media histórica por tiempo de evento: 2000@t3 llega ANTES que tres 100@t0,t1,t2 -> 2000 dispara HIGH_AMOUNT_ANOMALY
    cfg3 = _make_cfg(tmp_path / "mean", allowed_lateness_seconds=300, high_amount_usd_threshold=5000.0, velocity_max_tx=10)
    b3 = InMemoryKafkaBroker(num_partitions=1)
    b3.publish(cfg3.tx_topic, "ACC-SYN-00073", _mk_ev("TX-AVG-000004", "ACC-SYN-00073", "US", 2000.0, "2025-03-10T14:03:00.000000Z"))
    b3.publish(cfg3.tx_topic, "ACC-SYN-00073", _mk_ev("TX-AVG-000001", "ACC-SYN-00073", "US", 100.0, "2025-03-10T14:00:00.000000Z"))
    b3.publish(cfg3.tx_topic, "ACC-SYN-00073", _mk_ev("TX-AVG-000002", "ACC-SYN-00073", "US", 100.0, "2025-03-10T14:01:00.000000Z"))
    b3.publish(cfg3.tx_topic, "ACC-SYN-00073", _mk_ev("TX-AVG-000003", "ACC-SYN-00073", "US", 100.0, "2025-03-10T14:02:00.000000Z"))
    r3 = process_fintech_stream(b3, cfg3)
    assert r3.alerts_generated == 1
    with closing(sqlite3.connect(cfg3.warehouse_db_path)) as conn:
        live_alerts_3 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_3 == [("TX-AVG-000004", "HIGH_AMOUNT_ANOMALY")]
    reprocess_from_delta_ledger(cfg3)
    with closing(sqlite3.connect(cfg3.warehouse_db_path)) as conn:
        reproc_alerts_3 = conn.execute("SELECT tx_id, triggered_rules FROM fraud_alerts ORDER BY tx_id").fetchall()
    assert live_alerts_3 == reproc_alerts_3


def test_audit_round4_restart_with_skewed_partitions_preserves_slow_partition_travel_state(
    tmp_path: Path,
) -> None:
    cfg = _make_cfg(tmp_path / "skew_restart", num_partitions=4, impossible_travel_seconds=180)
    b_run1 = InMemoryKafkaBroker(num_partitions=4)

    # Elegir dos cuentas que caigan en particiones distintas
    acc_slow = "ACC-SYN-00010"
    p_slow = b_run1._partition(acc_slow)
    acc_fast = next(f"ACC-SYN-{i:05d}" for i in range(11, 100) if b_run1._partition(f"ACC-SYN-{i:05d}") != p_slow)

    def _ev(tx_id: str, acc: str, country: str, ts: str) -> bytes:
        return dumps_json_bytes(
            {
                "tx_id": tx_id,
                "account_id": acc,
                "card_token": "TOK-SYN00010ABCD",
                "merchant_id": "MRC-0001",
                "merchant_category": "grocery",
                "country": country,
                "currency": "USD",
                "amount": 35.0,
                "channel": "pos",
                "event_ts": ts,
                "schema_version": "1.0",
            }
        )

    # Corrida 1: partición rápida va 1 día adelantada respecto a la partición lenta
    b_run1.publish(cfg.tx_topic, acc_fast, _ev("TX-FAST-000001", acc_fast, "US", "2025-03-11T14:00:00.000000Z"))
    b_run1.publish(cfg.tx_topic, acc_slow, _ev("TX-SLOW-000001", acc_slow, "US", "2025-03-10T14:00:00.000000Z"))
    r1 = process_fintech_stream(b_run1, cfg)
    assert r1.unique_processed == 2 and r1.alerts_generated == 0

    # Reinicio (Corrida 2): nuevo evento en partición lenta cambia de país a los 45s -> DEBE disparar IMPOSSIBLE_TRAVEL
    b_run2 = InMemoryKafkaBroker(num_partitions=4)
    b_run2.publish(cfg.tx_topic, acc_slow, _ev("TX-SLOW-000002", acc_slow, "AR", "2025-03-10T14:00:45.000000Z"))
    r2 = process_fintech_stream(b_run2, cfg)
    assert r2.unique_processed == 1
    assert r2.alerts_generated == 1
    assert r2.alerts_by_rule.get("IMPOSSIBLE_TRAVEL") == 1


def test_audit_round5_future_event_skew_routed_to_dlq_without_advancing_watermark(tmp_path: Path) -> None:
    from datetime import datetime, timezone

    cfg = _make_cfg(tmp_path / "future_skew", num_partitions=1, allowed_lateness_seconds=30)
    broker = InMemoryKafkaBroker(num_partitions=1)
    ref_utc = datetime(2025, 3, 15, 12, 0, 0, tzinfo=timezone.utc)

    def _ev(tx_id: str, ts: str) -> bytes:
        return dumps_json_bytes(
            {
                "tx_id": tx_id,
                "account_id": "ACC-SYN-00055",
                "card_token": "TOK-SYN00055ABCD",
                "merchant_id": "MRC-0055",
                "merchant_category": "grocery",
                "country": "US",
                "currency": "USD",
                "amount": 42.0,
                "channel": "pos",
                "event_ts": ts,
                "schema_version": "1.0",
            }
        )

    # Eventos futuros corruptos/falsificados seguidos de un evento legítimo en la misma partición
    broker.publish(cfg.tx_topic, "ACC-SYN-00055", _ev("TX-FUT-000001", "2025-03-16T12:00:00.000000Z"))
    broker.publish(cfg.tx_topic, "ACC-SYN-00055", _ev("TX-FUT-000002", "2099-01-01T00:00:00.000000Z"))
    broker.publish(cfg.tx_topic, "ACC-SYN-00055", _ev("TX-LEG-000003", "2025-03-15T12:01:00.000000Z"))

    rep = process_fintech_stream(
        broker,
        cfg,
        reference_time_utc=ref_utc,
        max_future_skew_seconds=300,
    )
    assert rep.dlq_routed == 2
    assert rep.unique_processed == 1
    assert rep.late_accepted == 0
    assert rep.late_dropped == 0

    with closing(sqlite3.connect(cfg.warehouse_db_path)) as conn:
        ledger_rows = conn.execute("SELECT tx_id, is_late FROM transactions_ledger").fetchall()
        dlq_reasons = [r[0] for r in conn.execute("SELECT error_reason FROM dlq_events ORDER BY dlq_id").fetchall()]
    assert ledger_rows == [("TX-LEG-000003", 0)]
    assert len(dlq_reasons) == 2
    assert all("FUTURE_EVENT_SKEW" in reason for reason in dlq_reasons)





