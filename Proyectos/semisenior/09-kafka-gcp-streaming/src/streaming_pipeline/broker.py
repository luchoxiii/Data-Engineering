"""Abstracción de broker particionado (In-Memory local + adaptadores productivos Kafka y GCP Pub/Sub)."""

from __future__ import annotations

import time
import uuid
import zlib
from dataclasses import dataclass
from typing import Any, Protocol

try:
    from portfolio_fast_core import crc32_partition as _crc32_partition_rs
except (ImportError, OSError):  # pragma: no cover - fallback portátil a zlib stdlib
    _crc32_partition_rs = None


@dataclass(frozen=True)
class BrokerMessage:
    topic: str
    partition: int
    offset: int
    partition_key: str
    payload: bytes
    produced_monotonic_ns: int


class StreamBroker(Protocol):
    def publish(self, topic: str, partition_key: str, payload: bytes) -> BrokerMessage: ...
    def poll(self, topic: str, max_messages: int = 100) -> list[BrokerMessage]: ...
    def commit(self) -> None: ...
    def topic_count(self, topic: str) -> int: ...
    def flush(self, timeout_seconds: float = 10.0) -> None: ...
    def close(self) -> None: ...


class InMemoryPartitionedBroker:
    """Broker local tipo Kafka con particionamiento determinístico por clave y offsets por partición."""

    def __init__(self, num_partitions: int = 4) -> None:
        self.num_partitions = num_partitions
        self._topics: dict[str, list[list[BrokerMessage]]] = {}
        self._consumer_offsets: dict[str, list[int]] = {}

    def _ensure_topic(self, topic: str) -> None:
        if topic not in self._topics:
            self._topics[topic] = [[] for _ in range(self.num_partitions)]
            self._consumer_offsets[topic] = [0 for _ in range(self.num_partitions)]

    def _partition_for_key(self, key: str) -> int:
        if _crc32_partition_rs is not None:
            return _crc32_partition_rs(key, self.num_partitions)
        return zlib.crc32(key.encode("utf-8")) % self.num_partitions

    def publish(self, topic: str, partition_key: str, payload: bytes) -> BrokerMessage:
        self._ensure_topic(topic)
        part = self._partition_for_key(partition_key)
        bucket = self._topics[topic][part]
        msg = BrokerMessage(
            topic=topic,
            partition=part,
            offset=len(bucket),
            partition_key=partition_key,
            payload=payload,
            produced_monotonic_ns=time.perf_counter_ns(),
        )
        bucket.append(msg)
        return msg

    def poll(self, topic: str, max_messages: int = 100) -> list[BrokerMessage]:
        self._ensure_topic(topic)
        batch: list[BrokerMessage] = []
        offsets = self._consumer_offsets[topic]
        partitions = self._topics[topic]

        # Round-robin entre particiones preservando el orden estricto dentro de cada partición
        progressed = True
        while len(batch) < max_messages and progressed:
            progressed = False
            for part_idx in range(self.num_partitions):
                if len(batch) >= max_messages:
                    break
                cur = offsets[part_idx]
                if cur < len(partitions[part_idx]):
                    batch.append(partitions[part_idx][cur])
                    offsets[part_idx] = cur + 1
                    progressed = True
        return batch

    def topic_count(self, topic: str) -> int:
        self._ensure_topic(topic)
        return sum(len(part) for part in self._topics[topic])

    def partition_distribution(self, topic: str) -> list[int]:
        self._ensure_topic(topic)
        return [len(part) for part in self._topics[topic]]

    def commit(self) -> None:
        return None

    def flush(self, timeout_seconds: float = 10.0) -> None:
        return None

    def close(self) -> None:
        return None


class KafkaStreamBroker:
    """Adaptador productivo Apache Kafka (confluent-kafka) con timeouts acotados, idempotencia y SASL/TLS."""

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
    ) -> None:
        try:
            import confluent_kafka
        except ImportError as exc:
            raise RuntimeError(
                f"STREAM_BROKER_MODE='kafka' ({bootstrap_servers}) requiere `pip install -e .[kafka]` "
                "y el broker Kafka levantado (`podman compose up -d`). No se permite fallback silencioso."
            ) from exc

        self._ck = confluent_kafka
        self._poll_timeout = poll_timeout_seconds
        self._connect_timeout_sec = max(connect_timeout_ms / 1000.0, 2.0)
        self._published_counts: dict[str, int] = {}
        self._delivery_errors: list[str] = []
        self._subscribed_topic: str | None = None
        self._rebalance_completed: bool = False
        self._pending_commit: bool = False

        base_conf: dict[str, Any] = {
            "bootstrap.servers": bootstrap_servers,
            "security.protocol": security_protocol,
            "socket.timeout.ms": connect_timeout_ms,
        }
        if security_protocol in {"SASL_SSL", "SASL_PLAINTEXT"}:
            if not sasl_mechanism or not sasl_username or not sasl_password:
                raise ValueError(
                    f"KAFKA_SECURITY_PROTOCOL='{security_protocol}' requiere definir "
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
            "group.id": group_id or f"retail-stream-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": max(connect_timeout_ms * 2, 10_000),
        }

        self._producer = confluent_kafka.Producer(producer_conf)
        self._consumer = confluent_kafka.Consumer(consumer_conf)

        # Pre-check fail-fast de conectividad con timeout acotado (evita cuelgues silenciosos)
        try:
            self._producer.list_topics(timeout=connect_timeout_ms / 1000.0)
        except Exception as exc:
            self.close()
            raise RuntimeError(
                f"No se pudo conectar al broker Kafka en '{bootstrap_servers}' "
                f"(timeout={connect_timeout_ms}ms): {exc}"
            ) from exc

    def _on_delivery(self, err: Any, _msg: Any) -> None:
        if err is not None:
            self._delivery_errors.append(str(err))

    def publish(self, topic: str, partition_key: str, payload: bytes) -> BrokerMessage:
        key_bytes = partition_key.encode("utf-8")
        for attempt in range(5):
            try:
                try:
                    self._producer.produce(topic=topic, key=key_bytes, value=payload, on_delivery=self._on_delivery)
                except TypeError:
                    self._producer.produce(topic=topic, key=key_bytes, value=payload)
                break
            except BufferError:
                self._producer.poll(0.2)
                if attempt == 4:
                    raise RuntimeError(f"Kafka producer buffer lleno al publicar en '{topic}' tras 5 reintentos.")
        self._producer.poll(0)
        cnt = self._published_counts.get(topic, 0) + 1
        self._published_counts[topic] = cnt
        return BrokerMessage(
            topic=topic,
            partition=0,
            offset=cnt - 1,
            partition_key=partition_key,
            payload=payload,
            produced_monotonic_ns=time.perf_counter_ns(),
        )

    def poll(self, topic: str, max_messages: int = 100) -> list[BrokerMessage]:
        if self._subscribed_topic != topic:
            self._consumer.subscribe([topic])
            self._subscribed_topic = topic
            self._rebalance_completed = False

        # Espera rebalance inicial del consumer group para no salir con 0 mensajes en la primera lectura
        max_attempts = 1 if self._rebalance_completed else max(2, int(self._connect_timeout_sec / max(self._poll_timeout, 0.25)))
        out: list[BrokerMessage] = []
        for _ in range(max_attempts):
            raw_msgs = self._consumer.consume(num_messages=max_messages, timeout=self._poll_timeout)
            for m in raw_msgs or []:
                if m is None or m.error() is not None:
                    continue
                key_raw = m.key()
                pkey = key_raw.decode("utf-8", errors="replace") if isinstance(key_raw, (bytes, bytearray)) else str(key_raw or "")
                val = m.value()
                payload = bytes(val) if isinstance(val, (bytes, bytearray)) else b""
                out.append(
                    BrokerMessage(
                        topic=m.topic() or topic,
                        partition=int(m.partition()),
                        offset=int(m.offset()),
                        partition_key=pkey,
                        payload=payload,
                        produced_monotonic_ns=time.perf_counter_ns(),
                    )
                )
            if out:
                self._rebalance_completed = True
                self._pending_commit = True
                break
            assignment_fn = getattr(self._consumer, "assignment", None)
            if callable(assignment_fn) and assignment_fn():
                self._rebalance_completed = True
                break
        return out

    def commit(self) -> None:
        if self._pending_commit:
            self._consumer.commit(asynchronous=False)
            self._pending_commit = False

    def topic_count(self, topic: str) -> int:
        return self._published_counts.get(topic, 0)

    def flush(self, timeout_seconds: float = 10.0) -> None:
        remaining = self._producer.flush(timeout=timeout_seconds)
        if remaining:
            raise RuntimeError(f"Kafka flush expiró con {remaining} mensajes pendientes en buffer.")
        if self._delivery_errors:
            sample = self._delivery_errors[:3]
            self._delivery_errors.clear()
            raise RuntimeError(f"Kafka reportó errores de entrega al broker: {sample}")

    def close(self) -> None:
        try:
            self._producer.flush(timeout=5.0)
        finally:
            self._consumer.close()


class PubSubStreamBroker:
    """Adaptador productivo Google Cloud Pub/Sub (ADC OAuth sin JSON keys, timeouts acotados)."""

    def __init__(
        self,
        project_id: str,
        subscription: str,
        timeout_seconds: float = 10.0,
    ) -> None:
        try:
            from google.cloud import pubsub_v1
        except ImportError as exc:
            raise RuntimeError(
                f"STREAM_BROKER_MODE='pubsub' (proyecto '{project_id}') requiere `pip install -e .[gcp]` "
                "y credenciales ADC (`gcloud auth application-default login`)."
            ) from exc

        self._project_id = project_id
        self._subscription = subscription
        self._timeout = timeout_seconds
        self._publisher = pubsub_v1.PublisherClient()
        self._subscriber = pubsub_v1.SubscriberClient()
        self._published_counts: dict[str, int] = {}
        self._pending_ack_ids: list[str] = []
        self._sub_path = self._subscriber.subscription_path(project_id, subscription)

    def publish(self, topic: str, partition_key: str, payload: bytes) -> BrokerMessage:
        topic_path = self._publisher.topic_path(self._project_id, topic)
        fut = self._publisher.publish(topic_path, data=payload, partition_key=partition_key)
        fut.result(timeout=self._timeout)
        cnt = self._published_counts.get(topic, 0) + 1
        self._published_counts[topic] = cnt
        return BrokerMessage(
            topic=topic,
            partition=0,
            offset=cnt - 1,
            partition_key=partition_key,
            payload=payload,
            produced_monotonic_ns=time.perf_counter_ns(),
        )

    def poll(self, topic: str, max_messages: int = 100) -> list[BrokerMessage]:
        resp = self._subscriber.pull(
            request={"subscription": self._sub_path, "max_messages": max_messages},
            timeout=self._timeout,
        )
        received = list(resp.received_messages or [])
        if not received:
            return []
        out: list[BrokerMessage] = []
        for idx, rec in enumerate(received):
            # Diferir ACK hasta commit() post-persistencia (semántica at-least-once real sin pérdida)
            self._pending_ack_ids.append(rec.ack_id)
            attrs = dict(rec.message.attributes or {})
            out.append(
                BrokerMessage(
                    topic=topic,
                    partition=0,
                    offset=idx,
                    partition_key=attrs.get("partition_key", "pubsub"),
                    payload=bytes(rec.message.data),
                    produced_monotonic_ns=time.perf_counter_ns(),
                )
            )
        return out

    def topic_count(self, topic: str) -> int:
        return self._published_counts.get(topic, 0)

    def commit(self) -> None:
        if not self._pending_ack_ids:
            return
        ack_batch = list(self._pending_ack_ids)
        self._subscriber.acknowledge(
            request={"subscription": self._sub_path, "ack_ids": ack_batch},
            timeout=self._timeout,
        )
        self._pending_ack_ids.clear()

    def flush(self, timeout_seconds: float = 10.0) -> None:
        return None

    def close(self) -> None:
        self._subscriber.close()


def build_broker(
    broker_mode: str,
    num_partitions: int,
    bootstrap_servers: str,
    gcp_project_id: str,
    *,
    pubsub_subscription: str = "retail-orders-raw-sub",
    kafka_group_id: str = "",
    kafka_security_protocol: str = "PLAINTEXT",
    kafka_sasl_mechanism: str = "",
    kafka_sasl_username: str = "",
    kafka_sasl_password: str = "",
    kafka_ssl_ca_location: str = "",
    connect_timeout_ms: int = 5000,
    poll_timeout_seconds: float = 1.0,
) -> StreamBroker:
    """Construye el broker configurado (memory, kafka real o pubsub real) con fail-fast y timeouts acotados."""
    if broker_mode == "memory":
        return InMemoryPartitionedBroker(num_partitions=num_partitions)

    if broker_mode == "kafka":
        return KafkaStreamBroker(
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

    if broker_mode == "pubsub":
        return PubSubStreamBroker(
            project_id=gcp_project_id,
            subscription=pubsub_subscription,
            timeout_seconds=max(connect_timeout_ms / 1000.0, 5.0),
        )

    raise ValueError(f"STREAM_BROKER_MODE no soportado: '{broker_mode}'")
