"""Configuración centralizada endurecida (OWASP A02/A03/A04) para Kafka + GCP Streaming."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

def _detect_project_root() -> Path:
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "pyproject.toml").exists():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "pyproject.toml").exists():
        return cwd
    return candidate


PROJECT_ROOT = _detect_project_root()
TOPIC_RE = re.compile(r"^[A-Za-z0-9._-]{3,128}$")
GCP_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
GCP_REGION_RE = re.compile(r"^[a-z]+-[a-z]+\d{1,2}$")
GCS_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")
BQ_ID_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{1,62}$")
BOOTSTRAP_RE = re.compile(r"^[A-Za-z0-9._:-]{3,255}(?:,[A-Za-z0-9._:-]{3,255})*$")


@dataclass(frozen=True)
class GCPStreamingConfig:
    project_id: str = "demo-streaming-gcp-09"
    region: str = "us-central1"
    staging_bucket: str = "demo-streaming-gcp-09-dataflow"
    pubsub_topic: str = "retail-orders-raw"
    pubsub_dlq_topic: str = "retail-orders-dlq"
    pubsub_subscription: str = "retail-orders-raw-sub"
    bq_dataset: str = "streaming_retail"
    bq_events_table: str = "events_processed"
    bq_windows_table: str = "window_metrics_1m"
    bq_dlq_table: str = "dlq_events"
    bq_location: str = "US"
    worker_service_account: str = ""

    def __post_init__(self) -> None:
        if not GCP_PROJECT_RE.match(self.project_id):
            raise ValueError(f"GCP_PROJECT_ID inválido: '{self.project_id}'")
        if not GCP_REGION_RE.match(self.region):
            raise ValueError(f"GCP_REGION inválido: '{self.region}'")
        if not GCS_BUCKET_RE.match(self.staging_bucket):
            raise ValueError(f"GCS_STAGING_BUCKET inválido: '{self.staging_bucket}'")
        for fname, val in (
            ("PUBSUB_TOPIC", self.pubsub_topic),
            ("PUBSUB_DLQ_TOPIC", self.pubsub_dlq_topic),
            ("PUBSUB_SUBSCRIPTION", self.pubsub_subscription),
        ):
            if not TOPIC_RE.match(val):
                raise ValueError(f"{fname} inválido: '{val}'")
        for fname, val in (
            ("BQ_DATASET", self.bq_dataset),
            ("BQ_EVENTS_TABLE", self.bq_events_table),
            ("BQ_WINDOWS_TABLE", self.bq_windows_table),
            ("BQ_DLQ_TABLE", self.bq_dlq_table),
        ):
            if not BQ_ID_RE.match(val):
                raise ValueError(f"{fname} inválido para BigQuery: '{val}'")


@dataclass(frozen=True)
class StreamingConfig:
    broker_mode: str
    sink_mode: str
    kafka_bootstrap_servers: str
    main_topic: str
    dlq_topic: str
    alerts_topic: str
    num_partitions: int
    window_size_seconds: int
    allowed_lateness_seconds: int
    max_retries: int
    retry_backoff_ms: int
    error_rate_alert_threshold: float
    gcp: GCPStreamingConfig
    local_db_path: Path
    quarantine_dir: Path
    project_root: Path
    max_event_bytes: int = 65536
    default_events_count: int = 1500
    log_level: str = "INFO"
    kafka_group_id: str = ""
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: str = ""
    kafka_sasl_username: str = ""
    kafka_sasl_password: str = ""
    kafka_ssl_ca_location: str = ""
    connect_timeout_ms: int = 5000
    poll_timeout_seconds: float = 1.0

    def __post_init__(self) -> None:
        if self.broker_mode not in {"memory", "kafka", "pubsub"}:
            raise ValueError(
                f"STREAM_BROKER_MODE inválido: '{self.broker_mode}'. Usa 'memory', 'kafka' o 'pubsub'."
            )
        if self.sink_mode not in {"sqlite", "bigquery"}:
            raise ValueError(f"SINK_MODE inválido: '{self.sink_mode}'. Usa 'sqlite' o 'bigquery'.")
        if self.kafka_security_protocol not in {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}:
            raise ValueError(f"KAFKA_SECURITY_PROTOCOL inválido: '{self.kafka_security_protocol}'.")
        if not (500 <= self.connect_timeout_ms <= 60_000):
            raise ValueError("KAFKA_CONNECT_TIMEOUT_MS debe estar entre 500 y 60,000 ms.")
        if not BOOTSTRAP_RE.match(self.kafka_bootstrap_servers):
            raise ValueError(f"KAFKA_BOOTSTRAP_SERVERS inválido: '{self.kafka_bootstrap_servers}'")
        for fname, val in (
            ("MAIN_TOPIC", self.main_topic),
            ("DLQ_TOPIC", self.dlq_topic),
            ("ALERTS_TOPIC", self.alerts_topic),
        ):
            if not TOPIC_RE.match(val):
                raise ValueError(f"{fname} inválido: '{val}'")
        if not (1 <= self.num_partitions <= 128):
            raise ValueError("NUM_PARTITIONS debe estar entre 1 y 128.")
        if not (10 <= self.window_size_seconds <= 3600):
            raise ValueError("WINDOW_SIZE_SECONDS debe estar entre 10 y 3600.")
        if not (0 <= self.allowed_lateness_seconds <= 86400):
            raise ValueError("ALLOWED_LATENESS_SECONDS debe estar entre 0 y 86400.")
        if not (0 <= self.max_retries <= 10):
            raise ValueError("MAX_RETRIES debe estar entre 0 y 10.")
        if not (0 <= self.retry_backoff_ms <= 5000):
            raise ValueError("RETRY_BACKOFF_MS debe estar entre 0 y 5000.")
        if not (0.0 < self.error_rate_alert_threshold <= 1.0):
            raise ValueError("ERROR_RATE_ALERT_THRESHOLD debe estar en (0, 1].")
        if not (512 <= self.max_event_bytes <= 10 * 1024 * 1024):
            raise ValueError("MAX_EVENT_BYTES debe estar entre 512 bytes y 10 MB.")
        if not (10 <= self.default_events_count <= 500_000):
            raise ValueError("DEFAULT_EVENTS_COUNT debe estar entre 10 y 500,000.")

    @property
    def active_main_topic(self) -> str:
        """Resuelve el topic principal según el broker (Pub/Sub usa PUBSUB_TOPIC, Kafka/memory usan MAIN_TOPIC)."""
        return self.gcp.pubsub_topic if self.broker_mode == "pubsub" else self.main_topic

    @property
    def active_dlq_topic(self) -> str:
        """Resuelve el topic DLQ según el broker (Pub/Sub usa PUBSUB_DLQ_TOPIC, Kafka/memory usan DLQ_TOPIC)."""
        return self.gcp.pubsub_dlq_topic if self.broker_mode == "pubsub" else self.dlq_topic


def _resolve(raw: str, base: Path) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base / path).resolve()


def load_config(env_file: Path | None = None) -> StreamingConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    return StreamingConfig(
        broker_mode=os.getenv("STREAM_BROKER_MODE", "memory").strip().lower(),
        sink_mode=os.getenv("SINK_MODE", "sqlite").strip().lower(),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092").strip(),
        main_topic=os.getenv("MAIN_TOPIC", "retail.orders.raw").strip(),
        dlq_topic=os.getenv("DLQ_TOPIC", "retail.orders.dlq").strip(),
        alerts_topic=os.getenv("ALERTS_TOPIC", "retail.orders.alerts").strip(),
        num_partitions=int(os.getenv("NUM_PARTITIONS", "4")),
        window_size_seconds=int(os.getenv("WINDOW_SIZE_SECONDS", "60")),
        allowed_lateness_seconds=int(os.getenv("ALLOWED_LATENESS_SECONDS", "120")),
        max_retries=int(os.getenv("MAX_RETRIES", "3")),
        retry_backoff_ms=int(os.getenv("RETRY_BACKOFF_MS", "25")),
        error_rate_alert_threshold=float(os.getenv("ERROR_RATE_ALERT_THRESHOLD", "0.10")),
        gcp=GCPStreamingConfig(
            project_id=os.getenv("GCP_PROJECT_ID", "demo-streaming-gcp-09").strip(),
            region=os.getenv("GCP_REGION", "us-central1").strip(),
            staging_bucket=os.getenv("GCS_STAGING_BUCKET", "demo-streaming-gcp-09-dataflow").strip(),
            pubsub_topic=os.getenv("PUBSUB_TOPIC", "retail-orders-raw").strip(),
            pubsub_dlq_topic=os.getenv("PUBSUB_DLQ_TOPIC", "retail-orders-dlq").strip(),
            pubsub_subscription=os.getenv("PUBSUB_SUBSCRIPTION", "retail-orders-raw-sub").strip(),
            bq_dataset=os.getenv("BQ_DATASET", "streaming_retail").strip(),
            bq_events_table=os.getenv("BQ_EVENTS_TABLE", "events_processed").strip(),
            bq_windows_table=os.getenv("BQ_WINDOWS_TABLE", "window_metrics_1m").strip(),
            bq_dlq_table=os.getenv("BQ_DLQ_TABLE", "dlq_events").strip(),
            bq_location=os.getenv("BQ_LOCATION", "US").strip(),
            worker_service_account=os.getenv("DATAFLOW_WORKER_SA", "").strip(),
        ),
        local_db_path=_resolve(os.getenv("LOCAL_DB_PATH", "data/streaming_local.db"), PROJECT_ROOT),
        quarantine_dir=_resolve(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        project_root=PROJECT_ROOT,
        max_event_bytes=int(os.getenv("MAX_EVENT_BYTES", "65536")),
        default_events_count=int(os.getenv("DEFAULT_EVENTS_COUNT", "1500")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        kafka_group_id=os.getenv("KAFKA_GROUP_ID", "").strip(),
        kafka_security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip().upper(),
        kafka_sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "").strip().upper(),
        kafka_sasl_username=os.getenv("KAFKA_SASL_USERNAME", "").strip(),
        kafka_sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
        kafka_ssl_ca_location=os.getenv("KAFKA_SSL_CA_LOCATION", "").strip(),
        connect_timeout_ms=int(os.getenv("KAFKA_CONNECT_TIMEOUT_MS", "5000")),
        poll_timeout_seconds=float(os.getenv("KAFKA_POLL_TIMEOUT_SECONDS", "1.0")),
    )
