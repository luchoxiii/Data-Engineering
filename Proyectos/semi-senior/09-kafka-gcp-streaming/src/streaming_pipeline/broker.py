"""Abstracción de broker particionado (In-Memory local + adaptadores fail-fast Kafka y Pub/Sub)."""

from __future__ import annotations

import time
import zlib
from dataclasses import dataclass
from typing import Protocol

try:
    from portfolio_fast_core import crc32_partition as _crc32_partition_rs
except ImportError:  # pragma: no cover - fallback a zlib stdlib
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
    def topic_count(self, topic: str) -> int: ...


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


def build_broker(broker_mode: str, num_partitions: int, bootstrap_servers: str, gcp_project_id: str) -> StreamBroker:
    """Construye el broker configurado; falla rápido en modos cloud/Kafka sin dependencia activa."""
    if broker_mode == "memory":
        return InMemoryPartitionedBroker(num_partitions=num_partitions)

    if broker_mode == "kafka":
        try:
            import confluent_kafka  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                f"STREAM_BROKER_MODE='kafka' ({bootstrap_servers}) requiere `pip install -e .[kafka]` "
                "y el broker Kafka levantado (`podman compose up -d`). No se permite fallback silencioso."
            ) from exc
        raise RuntimeError(
            f"Adaptador Kafka detectado para '{bootstrap_servers}': usá el cliente productor/consumidor "
            "contra el broker activo o ejecutá en modo `--broker memory` para simulación local."
        )

    if broker_mode == "pubsub":
        try:
            from google.cloud import pubsub_v1  # noqa: F401
        except ImportError as exc:
            raise RuntimeError(
                f"STREAM_BROKER_MODE='pubsub' (proyecto '{gcp_project_id}') requiere `pip install -e .[gcp]` "
                "y credenciales ADC (`gcloud auth application-default login`)."
            ) from exc
        raise RuntimeError(
            f"Modo Pub/Sub configurado para '{gcp_project_id}': desplegá el job Dataflow descrito en README.md."
        )

    raise ValueError(f"STREAM_BROKER_MODE no soportado: '{broker_mode}'")
