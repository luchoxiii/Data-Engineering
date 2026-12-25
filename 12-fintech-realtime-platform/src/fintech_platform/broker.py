"""Broker particionado por account_id (CRC32 en Rust si disponible) + adaptador Kafka productivo."""

from __future__ import annotations

import time
import uuid
import zlib
from dataclasses import dataclass
from typing import Any, Protocol

from .logger import get_logger

logger = get_logger(__name__)

try:
    from portfolio_fast_core import crc32_partition as _crc32_partition_rs
except (ImportError, OSError):  # pragma: no cover - fallback portátil a zlib stdlib
    _crc32_partition_rs = None

_KAFKA_PARTITION_EOF_CODE = -191


@dataclass(frozen=True)
class KafkaRecord:
    topic: str
    partition: int
    offset: int
    key: str
    payload: bytes
    produced_ns: int


class EventBroker(Protocol):
    def publish(self, topic: str, key: str, payload: bytes) -> KafkaRecord: ...
    def poll(self, topic: str, max_messages: int = 250) -> list[KafkaRecord]: ...
    def commit(self) -> None: ...
    def topic_count(self, topic: str) -> int: ...
    def flush(self, timeout_seconds: float = 10.0) -> None: ...
    def close(self) -> None: ...


class InMemoryKafkaBroker:
    """Simulador determinístico tipo Kafka con particiones ordenadas por account_id."""

    def __init__(self, num_partitions: int = 6) -> None:
        if num_partitions <= 0:
            raise ValueError("num_partitions debe ser > 0.")
        self.num_partitions = num_partitions
        self._topics: dict[str, list[list[KafkaRecord]]] = {}
        self._offsets: dict[str, list[int]] = {}

    def _ensure(self, topic: str) -> None:
        if topic not in self._topics:
            self._topics[topic] = [[] for _ in range(self.num_partitions)]
            self._offsets[topic] = [0 for _ in range(self.num_partitions)]

    def _partition(self, key: str) -> int:
        if _crc32_partition_rs is not None:
            return _crc32_partition_rs(key, self.num_partitions)
        return zlib.crc32(key.encode("utf-8")) % self.num_partitions

    def publish(self, topic: str, key: str, payload: bytes) -> KafkaRecord:
        self._ensure(topic)
        part = self._partition(key)
        bucket = self._topics[topic][part]
        rec = KafkaRecord(
            topic=topic,
            partition=part,
            offset=len(bucket),
            key=key,
            payload=payload,
            produced_ns=time.perf_counter_ns(),
        )
        bucket.append(rec)
        return rec

    def poll(self, topic: str, max_messages: int = 250) -> list[KafkaRecord]:
        self._ensure(topic)
        batch: list[KafkaRecord] = []
        offsets = self._offsets[topic]
        parts = self._topics[topic]
        progressed = True
        while len(batch) < max_messages and progressed:
            progressed = False
            for idx in range(self.num_partitions):
                if len(batch) >= max_messages:
                    break
                cur = offsets[idx]
                if cur < len(parts[idx]):
                    batch.append(parts[idx][cur])
                    offsets[idx] = cur + 1
                    progressed = True
        return batch

    def commit(self) -> None:
        return None

    def topic_count(self, topic: str) -> int:
        self._ensure(topic)
        return sum(len(p) for p in self._topics[topic])

    def partition_distribution(self, topic: str) -> list[int]:
        self._ensure(topic)
        return [len(p) for p in self._topics[topic]]

    def flush(self, timeout_seconds: float = 10.0) -> None:
        return None

    def close(self) -> None:
        return None


class ConfluentKafkaBroker:
    """Adaptador productivo Apache Kafka (confluent-kafka) con idempotencia, SASL/TLS, backpressure y commit post-proceso."""

    def __init__(
        self,
        bootstrap_servers: str,
        group_id: str = "",
        security_protocol: str = "PLAINTEXT",
        sasl_mechanism: str = "",
        sasl_username: str = "",
        sasl_password: str = "",
        ssl_ca_location: str = "",
        connect_timeout_ms: int = 5000,
        poll_timeout_seconds: float = 1.0,
        rebalance_max_empty_polls: int = 3,
    ) -> None:
        try:
            import confluent_kafka
        except ImportError as exc:
            raise RuntimeError(
                f"STREAM_MODE='kafka' ({bootstrap_servers}) requiere `pip install -e .[kafka]` "
                "y levantar el cluster con `podman compose up -d`. Sin fallback silencioso."
            ) from exc

        self._poll_timeout = poll_timeout_seconds
        self._rebalance_max_empty_polls = max(1, rebalance_max_empty_polls)
        self._published_counts: dict[str, int] = {}
        self._delivery_errors: list[str] = []
        self._subscribed_topic: str | None = None
        self._has_uncommitted = False

        base_conf: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "security.protocol": security_protocol,
            "socket.timeout.ms": connect_timeout_ms,
        }
        if security_protocol in {"SASL_SSL", "SASL_PLAINTEXT"}:
            if not (sasl_mechanism and sasl_username and sasl_password):
                raise ValueError(
                    f"KAFKA_SECURITY_PROTOCOL='{security_protocol}' requiere "
                    "KAFKA_SASL_MECHANISM, KAFKA_SASL_USERNAME y KAFKA_SASL_PASSWORD."
                )
            base_conf["sasl.mechanisms"] = sasl_mechanism
            base_conf["sasl.username"] = sasl_username
            base_conf["sasl.password"] = sasl_password
        if ssl_ca_location:
            base_conf["ssl.ca.location"] = ssl_ca_location

        producer_conf = {
            **base_conf,
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "snappy",
            "message.timeout.ms": max(connect_timeout_ms * 2, 10_000),
        }
        consumer_conf = {
            **base_conf,
            "group.id": group_id or f"fintech-fraud-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": max(connect_timeout_ms * 2, 10_000),
        }

        self._producer = confluent_kafka.Producer(producer_conf)
        self._consumer = confluent_kafka.Consumer(consumer_conf)

        try:
            self._producer.list_topics(timeout=connect_timeout_ms / 1000.0)
        except Exception as exc:
            self.close()
            raise RuntimeError(
                f"No se pudo conectar al broker Kafka '{bootstrap_servers}' "
                f"(timeout={connect_timeout_ms}ms): {exc}"
            ) from exc

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))

    def publish(self, topic: str, key: str, payload: bytes) -> KafkaRecord:
        key_bytes = key.encode("utf-8")
        # Manejo de backpressure ante BufferError en ráfagas altas (--load-test)
        for attempt in range(5):
            try:
                try:
                    self._producer.produce(topic=topic, key=key_bytes, value=payload, on_delivery=self._on_delivery)
                except TypeError:
                    self._producer.produce(topic=topic, key=key_bytes, value=payload)
                break
            except BufferError:
                if attempt == 4:
                    raise
                self._producer.poll(0.2)
        self._producer.poll(0)
        cnt = self._published_counts.get(topic, 0) + 1
        self._published_counts[topic] = cnt
        return KafkaRecord(
            topic=topic,
            partition=0,
            offset=cnt - 1,
            key=key,
            payload=payload,
            produced_ns=time.perf_counter_ns(),
        )

    def _is_eof_error(self, err: Any) -> bool:
        code_fn = getattr(err, "code", None)
        if callable(code_fn):
            try:
                return int(code_fn()) == _KAFKA_PARTITION_EOF_CODE
            except (TypeError, ValueError):
                return False
        return "_PARTITION_EOF" in str(err)

    def poll(self, topic: str, max_messages: int = 250) -> list[KafkaRecord]:
        just_subscribed = False
        if self._subscribed_topic != topic:
            self._consumer.subscribe([topic])
            self._subscribed_topic = topic
            just_subscribed = True

        # En Kafka real, el rebalanceo inicial puede devolver [] en el primer poll mientras asigna particiones
        attempts = self._rebalance_max_empty_polls if just_subscribed else 1
        raw_msgs: list[Any] = []
        for idx in range(attempts):
            raw_msgs = list(self._consumer.consume(num_messages=max_messages, timeout=self._poll_timeout) or [])
            if raw_msgs:
                break
            assign_fn = getattr(self._consumer, "assignment", None)
            if not callable(assign_fn):
                break
            if assign_fn() and idx > 0:
                break

        out: list[KafkaRecord] = []
        for m in raw_msgs:
            if m is None:
                continue
            err = m.error()
            if err is not None:
                if self._is_eof_error(err):
                    continue
                raise RuntimeError(f"Error de consumo Kafka en topic '{topic}': {err}")
            kraw = m.key()
            key_s = kraw.decode("utf-8", errors="replace") if isinstance(kraw, (bytes, bytearray)) else str(kraw or "")
            vraw = m.value()
            payload = bytes(vraw) if isinstance(vraw, (bytes, bytearray)) else b""
            out.append(
                KafkaRecord(
                    topic=m.topic() or topic,
                    partition=int(m.partition()),
                    offset=int(m.offset()),
                    key=key_s,
                    payload=payload,
                    produced_ns=time.perf_counter_ns(),
                )
            )
        if out:
            self._has_uncommitted = True
        return out

    def commit(self) -> None:
        """Confirma offsets solo después de persistir exitosamente el lote (semántica at-least-once)."""
        if self._has_uncommitted:
            self._consumer.commit(asynchronous=False)
            self._has_uncommitted = False

    def topic_count(self, topic: str) -> int:
        return self._published_counts.get(topic, 0)

    def flush(self, timeout_seconds: float = 10.0) -> None:
        rem = self._producer.flush(timeout=timeout_seconds)
        if rem:
            raise RuntimeError(f"Kafka flush expiró con {rem} mensajes pendientes.")
        if self._delivery_errors:
            sample = self._delivery_errors[:3]
            self._delivery_errors.clear()
            raise RuntimeError(f"Kafka reportó errores de entrega: {sample}")

    def close(self) -> None:
        try:
            self._producer.flush(timeout=5.0)
        finally:
            self._consumer.close()


def build_broker(
    stream_mode: str,
    num_partitions: int,
    bootstrap_servers: str,
    *,
    kafka_group_id: str = "",
    kafka_security_protocol: str = "PLAINTEXT",
    kafka_sasl_mechanism: str = "",
    kafka_sasl_username: str = "",
    kafka_sasl_password: str = "",
    kafka_ssl_ca_location: str = "",
    connect_timeout_ms: int = 5000,
    poll_timeout_seconds: float = 1.0,
) -> EventBroker:
    if stream_mode == "memory":
        return InMemoryKafkaBroker(num_partitions=num_partitions)
    if stream_mode == "kafka":
        return ConfluentKafkaBroker(
            bootstrap_servers=bootstrap_servers,
            group_id=kafka_group_id,
            security_protocol=kafka_security_protocol,
            sasl_mechanism=kafka_sasl_mechanism,
            sasl_username=kafka_sasl_username,
            sasl_password=kafka_sasl_password,
            ssl_ca_location=kafka_ssl_ca_location,
            connect_timeout_ms=connect_timeout_ms,
            poll_timeout_seconds=poll_timeout_seconds,
        )
    raise ValueError(f"STREAM_MODE no soportado: '{stream_mode}'")
