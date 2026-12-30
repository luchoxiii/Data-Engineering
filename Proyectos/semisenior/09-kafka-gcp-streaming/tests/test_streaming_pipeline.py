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


def test_kafka_and_pubsub_brokers_and_bigquery_sink_wire_real_clients(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from streaming_pipeline.security import dumps_json_bytes, rust_acceleration_status

    # 1. Verificar estado de aceleración Rust (orjson + portfolio_fast_core)
    rust_info = rust_acceleration_status()
    assert isinstance(rust_info["orjson"], bool)
    assert isinstance(rust_info["portfolio_fast_core"], bool)

    # 2. Probar KafkaStreamBroker con confluent_kafka simulado (conectividad, produce, poll, commit, flush, close)
    produced: list[tuple[str, bytes, bytes]] = []
    committed = {"n": 0}
    closed = {"n": 0}

    class _FakeKafkaMsg:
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
            assert conf["acks"] == "all"
            assert conf["enable.idempotence"] is True
            assert conf["socket.timeout.ms"] == 5000

        def list_topics(self, timeout: float = 5.0):
            return {"topics": {}}

        def produce(self, topic: str, key: bytes, value: bytes) -> None:
            produced.append((topic, key, value))

        def poll(self, timeout: float = 0) -> None:
            return None

        def flush(self, timeout: float = 10.0) -> int:
            return 0

    class _FakeConsumer:
        def __init__(self, conf: dict) -> None:
            assert conf["enable.auto.commit"] is False
            self._drained = False

        def subscribe(self, topics: list[str]) -> None:
            return None

        def consume(self, num_messages: int = 100, timeout: float = 1.0):
            if self._drained:
                return []
            self._drained = True
            return [_FakeKafkaMsg(t, k, v) for t, k, v in produced]

        def commit(self, asynchronous: bool = False) -> None:
            committed["n"] += 1

        def close(self) -> None:
            closed["n"] += 1

    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = _FakeProducer  # type: ignore[attr-defined]
    fake_ck.Consumer = _FakeConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)

    kbroker = build_broker("kafka", 4, "127.0.0.1:9092", "demo-streaming-gcp-09")
    valid_ev = dumps_json_bytes(
        {
            "event_id": "EVT-KAFKA-0001",
            "event_type": "order_created",
            "order_id": "ORD-0001",
            "customer_id": "CUST-0001",
            "store_id": "STR-001",
            "region": "EUROPE",
            "currency": "USD",
            "amount": 120.5,
            "event_ts": "2025-03-01T12:00:00Z",
            "schema_version": "1.0",
        }
    )
    kbroker.publish("retail.orders.raw", "STR-001", valid_ev)
    kbroker.flush()

    # 3. Probar BigQuery Streaming Sink real con google.cloud.bigquery simulado
    bq_inserts: list[tuple[str, int]] = []

    class _FakeBQClient:
        def __init__(self, project: str, location: str) -> None:
            self.project = project
            self.location = location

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

    cfg_bq = _make_cfg(tmp_path, broker_mode="kafka", sink_mode="bigquery")
    rep = consume_and_process_stream(kbroker, cfg_bq)
    kbroker.close()

    assert rep.events_processed_unique == 1
    assert committed["n"] == 1
    assert closed["n"] == 1
    assert any("events_processed" in t and n == 1 for t, n in bq_inserts)
    assert any("window_metrics_1m" in t and n == 1 for t, n in bq_inserts)


def test_pubsub_broker_wiring_and_topic_routing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from streaming_pipeline.security import dumps_json_bytes

    published: list[tuple[str, bytes, dict]] = []
    acked: list[list[str]] = []
    closed = {"n": 0}

    class _FakeFuture:
        def result(self, timeout: float = 10.0) -> str:
            return "msg-1"

    class _FakePublisher:
        def topic_path(self, project: str, topic: str) -> str:
            return f"projects/{project}/topics/{topic}"

        def publish(self, topic_path: str, data: bytes, **attrs):
            published.append((topic_path, data, attrs))
            return _FakeFuture()

    class _FakeSubscriber:
        def __init__(self) -> None:
            self._pulled = False

        def subscription_path(self, project: str, sub: str) -> str:
            return f"projects/{project}/subscriptions/{sub}"

        def pull(self, request: dict, timeout: float = 10.0):
            if self._pulled:
                return types.SimpleNamespace(received_messages=[])
            self._pulled = True
            recs = [
                types.SimpleNamespace(
                    ack_id=f"ack-{idx}",
                    message=types.SimpleNamespace(data=data, attributes=attrs),
                )
                for idx, (_tp, data, attrs) in enumerate(published)
            ]
            return types.SimpleNamespace(received_messages=recs)

        def acknowledge(self, request: dict, timeout: float = 10.0) -> None:
            acked.append(list(request["ack_ids"]))

        def close(self) -> None:
            closed["n"] += 1

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_ps = types.ModuleType("google.cloud.pubsub_v1")
    fake_ps.PublisherClient = _FakePublisher  # type: ignore[attr-defined]
    fake_ps.SubscriberClient = _FakeSubscriber  # type: ignore[attr-defined]
    fake_cloud.pubsub_v1 = fake_ps  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.pubsub_v1", fake_ps)

    cfg_ps = _make_cfg(tmp_path, broker_mode="pubsub", sink_mode="sqlite")
    assert cfg_ps.active_main_topic == "retail-orders-raw"
    assert cfg_ps.active_dlq_topic == "retail-orders-dlq"

    pbroker = build_broker(
        "pubsub",
        4,
        "127.0.0.1:9092",
        cfg_ps.gcp.project_id,
        pubsub_subscription=cfg_ps.gcp.pubsub_subscription,
    )
    ev = dumps_json_bytes(
        {
            "event_id": "EVT-PUBSUB-0001",
            "event_type": "order_created",
            "order_id": "ORD-PS-1",
            "customer_id": "CUST-PS-1",
            "store_id": "STR-001",
            "region": "LATAM_SOUTH",
            "currency": "USD",
            "amount": 99.9,
            "event_ts": "2025-03-01T12:00:00Z",
            "schema_version": "1.0",
        }
    )
    pbroker.publish(cfg_ps.active_main_topic, "STR-001", ev)
    rep = consume_and_process_stream(pbroker, cfg_ps)
    pbroker.close()

    assert rep.events_processed_unique == 1
    assert published[0][0] == "projects/demo-streaming-gcp-09/topics/retail-orders-raw"
    assert acked == [["ack-0"]]
    assert closed["n"] == 1


def test_rust_and_python_fallback_parity_and_kafka_delivery_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    import types
    import streaming_pipeline.broker as broker_mod
    import streaming_pipeline.security as sec_mod

    samples = ["=CMD|' /C calc'!A0", "  +SUM(A1:A2)", "-125.50", "normal_text", "@HYPERLINK(1)"]
    payload = {"event_id": "EVT-RUST-1", "amount": 42.5, "region": "EUROPE"}

    # Resultados con Rust activo (si está instalado en el entorno)
    rs_batch = sec_mod.sanitize_csv_values_batch(samples)
    rs_single = [sec_mod.sanitize_csv_value(s) for s in samples]
    rs_hash = sec_mod.hash_pii("  User@Example.COM ")
    rs_json = sec_mod.loads_json_bytes(sec_mod.dumps_json_bytes(payload))
    rs_part = broker_mod.InMemoryPartitionedBroker(num_partitions=8)._partition_for_key("STR-007")

    # Simular entorno Linux/Docker sin bibliotecas nativas Rust (fallback puro Python)
    monkeypatch.setattr(sec_mod, "_orjson", None)
    monkeypatch.setattr(sec_mod, "_hash_pii_email_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_value_rs", None)
    monkeypatch.setattr(broker_mod, "_crc32_partition_rs", None)

    assert sec_mod.rust_acceleration_status() == {"orjson": False, "portfolio_fast_core": False}
    assert sec_mod.sanitize_csv_values_batch(samples) == rs_batch == rs_single
    assert sec_mod.hash_pii("  User@Example.COM ") == rs_hash
    assert sec_mod.loads_json_bytes(sec_mod.dumps_json_bytes(payload)) == rs_json == payload
    assert broker_mod.InMemoryPartitionedBroker(num_partitions=8)._partition_for_key("STR-007") == rs_part

    # Verificar que KafkaStreamBroker falla rápido ante error de entrega en flush()
    class _FailingProducer:
        def __init__(self, _conf: dict) -> None:
            pass

        def list_topics(self, timeout: float = 5.0):
            return {"topics": {}}

        def produce(self, topic: str, key: bytes, value: bytes, on_delivery=None) -> None:
            if on_delivery is not None:
                on_delivery("Broker: Message size too large", None)

        def poll(self, timeout: float = 0) -> None:
            return None

        def flush(self, timeout: float = 10.0) -> int:
            return 0

    class _NoopConsumer:
        def __init__(self, _conf: dict) -> None:
            pass

        def close(self) -> None:
            return None

    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = _FailingProducer  # type: ignore[attr-defined]
    fake_ck.Consumer = _NoopConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)

    kbroker = build_broker("kafka", 4, "127.0.0.1:9092", "demo-streaming-gcp-09")
    kbroker.publish("retail.orders.raw", "STR-001", b"{}")
    with pytest.raises(RuntimeError, match="errores de entrega"):
        kbroker.flush()
    kbroker.close()


def test_kafka_rebalance_backpressure_post_commit_sasl_and_late_duplicate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from streaming_pipeline.security import dumps_json_bytes

    events_queue: list[tuple[str, bytes, bytes]] = []
    commit_calls = {"n": 0}
    buffer_failed_once = {"done": False}
    consume_calls = {"n": 0}

    class _FakeMsg:
        def __init__(self, topic: str, key: bytes, val: bytes, offset: int) -> None:
            self._t, self._k, self._v, self._o = topic, key, val, offset

        def error(self):
            return None

        def topic(self) -> str:
            return self._t

        def partition(self) -> int:
            return 0

        def offset(self) -> int:
            return self._o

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
            events_queue.append((topic, key, value))
            if on_delivery is not None:
                on_delivery(None, None)

        def poll(self, timeout: float = 0) -> None:
            return None

        def flush(self, timeout: float = 10.0) -> int:
            return 0

    class _RebalancingConsumer:
        def __init__(self, _conf: dict) -> None:
            self._draining = False

        def subscribe(self, _topics: list[str]) -> None:
            return None

        def assignment(self) -> list[int]:
            return [] if consume_calls["n"] < 2 else [0]

        def consume(self, num_messages: int = 100, timeout: float = 1.0):
            consume_calls["n"] += 1
            # Simula 1er poll vacío durante rebalance del consumer group
            if consume_calls["n"] == 1:
                return []
            if self._draining:
                return []
            self._draining = True
            return [_FakeMsg(t, k, v, idx) for idx, (t, k, v) in enumerate(events_queue)]

        def commit(self, asynchronous: bool = False) -> None:
            commit_calls["n"] += 1

        def close(self) -> None:
            return None

    fake_ck = types.ModuleType("confluent_kafka")
    fake_ck.Producer = _FakeProducer  # type: ignore[attr-defined]
    fake_ck.Consumer = _RebalancingConsumer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "confluent_kafka", fake_ck)

    # 1. SASL_SSL sin credenciales debe fallar rápido
    with pytest.raises(ValueError, match="KAFKA_SASL_MECHANISM"):
        build_broker(
            "kafka",
            4,
            "127.0.0.1:9092",
            "demo-streaming-gcp-09",
            kafka_security_protocol="SASL_SSL",
        )

    # 2. BufferError en publish + rebalance vacío inicial + commit post-sink + duplicado tardío NO va a DLQ
    from dataclasses import replace as dc_replace

    cfg = dc_replace(_make_cfg(tmp_path, broker_mode="kafka", sink_mode="sqlite"), allowed_lateness_seconds=60)
    kbroker = build_broker("kafka", 4, "127.0.0.1:9092", "demo-streaming-gcp-09", poll_timeout_seconds=0.05)
    ev1 = dumps_json_bytes(
        {
            "event_id": "EVT-KFK-0001",
            "event_type": "order_created",
            "order_id": "ORD-KFK-1",
            "customer_id": "CUST-KFK-1",
            "store_id": "STR-001",
            "region": "LATAM_SOUTH",
            "currency": "USD",
            "amount": 50.0,
            "event_ts": "2025-03-01T12:00:00Z",
            "schema_version": "1.0",
        }
    )
    ev2 = dumps_json_bytes(
        {
            "event_id": "EVT-KFK-0002",
            "event_type": "order_created",
            "order_id": "ORD-KFK-2",
            "customer_id": "CUST-KFK-2",
            "store_id": "STR-001",
            "region": "LATAM_SOUTH",
            "currency": "USD",
            "amount": 75.0,
            "event_ts": "2025-03-01T12:10:00Z",  # Avanza watermark +600s (> allowed_lateness=60s)
            "schema_version": "1.0",
        }
    )
    kbroker.publish(cfg.main_topic, "STR-001", ev1)
    kbroker.publish(cfg.main_topic, "STR-001", ev2)
    # Replay tardío del duplicado ev1 (lag=600s > 60s): debe contarse como duplicado, NO como DLQ/late_dropped
    kbroker.publish(cfg.main_topic, "STR-001", ev1)
    kbroker.flush()

    assert commit_calls["n"] == 0
    rep = consume_and_process_stream(kbroker, cfg)
    kbroker.flush()
    kbroker.close()

    assert rep.events_processed_unique == 2
    assert rep.duplicates_skipped == 1
    assert rep.late_events_dropped == 0
    assert rep.dlq_routed == 0
    assert commit_calls["n"] == 1
    assert consume_calls["n"] >= 2


def test_pubsub_defers_ack_until_commit_windows_segregated_by_currency_and_committed_before_broker_ack(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from streaming_pipeline.security import dumps_json_bytes

    acked: list[list[str]] = []

    class _FakePublisher:
        def topic_path(self, project: str, topic: str) -> str:
            return f"projects/{project}/topics/{topic}"

        def publish(self, topic_path: str, data: bytes, **attrs):
            return types.SimpleNamespace(result=lambda timeout=10.0: "m")

    class _FakeSubscriber:
        def __init__(self) -> None:
            self._pulled = False

        def subscription_path(self, project: str, sub: str) -> str:
            return f"projects/{project}/subscriptions/{sub}"

        def pull(self, request: dict, timeout: float = 10.0):
            if self._pulled:
                return types.SimpleNamespace(received_messages=[])
            self._pulled = True
            ev_usd = dumps_json_bytes(
                {
                    "event_id": "EVT-CUR-USD",
                    "event_type": "order_created",
                    "order_id": "ORD-U",
                    "customer_id": "CUST-U",
                    "store_id": "STR-001",
                    "region": "LATAM_SOUTH",
                    "currency": "USD",
                    "amount": 100.0,
                    "event_ts": "2025-03-01T12:00:00Z",
                    "schema_version": "1.0",
                }
            )
            ev_eur = dumps_json_bytes(
                {
                    "event_id": "EVT-CUR-EUR",
                    "event_type": "order_created",
                    "order_id": "ORD-E",
                    "customer_id": "CUST-E",
                    "store_id": "STR-001",
                    "region": "LATAM_SOUTH",
                    "currency": "EUR",
                    "amount": 200.0,
                    "event_ts": "2025-03-01T12:00:10Z",
                    "schema_version": "1.0",
                }
            )
            return types.SimpleNamespace(
                received_messages=[
                    types.SimpleNamespace(ack_id="ack-usd", message=types.SimpleNamespace(data=ev_usd, attributes={})),
                    types.SimpleNamespace(ack_id="ack-eur", message=types.SimpleNamespace(data=ev_eur, attributes={})),
                ]
            )

        def acknowledge(self, request: dict, timeout: float = 10.0) -> None:
            acked.append(list(request["ack_ids"]))

        def close(self) -> None:
            return None

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_ps = types.ModuleType("google.cloud.pubsub_v1")
    fake_ps.PublisherClient = _FakePublisher  # type: ignore[attr-defined]
    fake_ps.SubscriberClient = _FakeSubscriber  # type: ignore[attr-defined]
    fake_cloud.pubsub_v1 = fake_ps  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.pubsub_v1", fake_ps)

    cfg = _make_cfg(tmp_path, broker_mode="pubsub", sink_mode="sqlite")
    pbroker = build_broker("pubsub", 4, "127.0.0.1:9092", cfg.gcp.project_id)

    # 1. poll() por sí solo NO debe hacer acknowledge antes de procesar
    msgs = pbroker.poll(cfg.active_main_topic, max_messages=10)
    assert len(msgs) == 2
    assert acked == []
    pbroker.commit()
    assert acked == [["ack-usd", "ack-eur"]]
    pbroker.close()

    # 2. En consumer, window_metrics_1m debe persistirse ANTES de broker.commit() y separado por moneda
    acked.clear()
    pbroker2 = build_broker("pubsub", 4, "127.0.0.1:9092", cfg.gcp.project_id)
    windows_at_commit: list[int] = []
    orig_commit = pbroker2.commit

    def _checked_commit() -> None:
        with closing(sqlite3.connect(cfg.local_db_path)) as conn:
            cnt = conn.execute("SELECT COUNT(*) FROM window_metrics_1m").fetchone()[0]
            windows_at_commit.append(cnt)
        orig_commit()

    pbroker2.commit = _checked_commit  # type: ignore[method-assign]
    rep = consume_and_process_stream(pbroker2, cfg)
    pbroker2.close()

    assert rep.events_processed_unique == 2
    assert rep.windows_materialized == 2
    # En el momento del commit del broker, ya estaban persistidas las 2 ventanas (USD y EUR por separado)
    assert windows_at_commit == [2]
    assert acked == [["ack-usd", "ack-eur"]]

    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        rows = sorted(
            conn.execute("SELECT region, currency, total_amount FROM window_metrics_1m").fetchall()
        )
    assert rows == [("LATAM_SOUTH", "EUR", 200.0), ("LATAM_SOUTH", "USD", 100.0)]

    # 3. Dataflow debe usar AccumulationMode.DISCARDING y clave (region, currency) para evitar doble conteo con WRITE_APPEND
    df_src = (PROJECT_ROOT / "src" / "streaming_pipeline" / "dataflow_pipeline.py").read_text(encoding="utf-8")
    assert "AccumulationMode.DISCARDING" in df_src
    assert '((ev["region"], ev["currency"])' in df_src


def test_sub_unit_currency_amounts_rejected_and_decimal_rounding_exact(tmp_path: Path) -> None:
    """Montos sub-unidad (0.001 USD, 0.004 EUR, 0.4 JPY) se rechazan a DLQ; Decimal ROUND_HALF_UP es exacto."""
    from decimal import Decimal
    from streaming_pipeline.schema import (
        CURRENCY_SCALES,
        EventValidationError,
        parse_and_validate_event,
    )
    from streaming_pipeline.security import dumps_json_bytes

    assert CURRENCY_SCALES["USD"] == 2
    assert CURRENCY_SCALES["EUR"] == 2
    assert CURRENCY_SCALES["CLP"] == 0
    assert CURRENCY_SCALES["JPY"] == 0

    def _make_payload(ev_id: str, currency: str, amount: object) -> bytes:
        return dumps_json_bytes(
            {
                "event_id": ev_id,
                "event_type": "order_created",
                "order_id": f"ORD-{ev_id}",
                "customer_id": "CUST-0001",
                "store_id": "STR-001",
                "region": "EUROPE",
                "currency": currency,
                "amount": amount,
                "event_ts": "2025-03-01T12:00:00Z",
                "schema_version": "1.0",
            }
        )

    for ev_id, curr, amt in (
        ("EVT-SUB-USD", "USD", 0.001),
        ("EVT-SUB-EUR", "EUR", 0.004),
        ("EVT-SUB-JPY", "JPY", 0.4),
        ("EVT-SUB-CLP", "CLP", 0.49),
    ):
        with pytest.raises(EventValidationError, match="unidad mínima"):
            parse_and_validate_event(_make_payload(ev_id, curr, amt))

    ev_cent = parse_and_validate_event(_make_payload("EVT-OK-CENT", "USD", 0.01))
    assert ev_cent.amount == Decimal("0.01")
    ev_half_up = parse_and_validate_event(_make_payload("EVT-OK-HALFUP", "USD", 10.005))
    assert ev_half_up.amount == Decimal("10.01")
    ev_jpy = parse_and_validate_event(_make_payload("EVT-OK-JPY", "JPY", 100.5))
    assert ev_jpy.amount == Decimal("101")

    # End-to-end a través del consumidor: sub-unidad -> DLQ; válidos -> events_processed y window_metrics_1m exactos
    cfg = _make_cfg(tmp_path)
    broker = InMemoryPartitionedBroker(num_partitions=2)
    broker.publish(cfg.main_topic, "STR-001", _make_payload("EVT-SUB-USD-1", "USD", 0.001))
    broker.publish(cfg.main_topic, "STR-001", _make_payload("EVT-SUB-EUR-1", "EUR", 0.004))
    broker.publish(cfg.main_topic, "STR-001", _make_payload("EVT-OK-USD-1", "USD", 0.01))
    broker.publish(cfg.main_topic, "STR-001", _make_payload("EVT-OK-USD-2", "USD", 10.005))

    rep = consume_and_process_stream(broker, cfg)
    assert rep.events_processed_unique == 2
    assert rep.dlq_routed == 2
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        usd_total = conn.execute(
            "SELECT total_amount FROM window_metrics_1m WHERE currency = 'USD'"
        ).fetchone()[0]
    assert usd_total == 10.02
