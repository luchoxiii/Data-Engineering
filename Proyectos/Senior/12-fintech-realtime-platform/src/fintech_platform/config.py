"""Configuración tipada de la plataforma fintech en tiempo real."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VALID_STREAM_MODES = frozenset({"memory", "kafka"})
VALID_WAREHOUSE_MODES = frozenset({"sqlite", "bigquery", "redshift"})
VALID_KAFKA_SECURITY_PROTOCOLS = frozenset({"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"})
SAFE_BOOTSTRAP_RE = re.compile(r"^[A-Za-z0-9._:-]+(,[A-Za-z0-9._:-]+)*$")
SAFE_SQL_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{1,62}$")
GCP_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
BQ_LOCATION_RE = re.compile(r"^[A-Za-z0-9-]{2,32}$")


@dataclass(frozen=True)
class FintechConfig:
    stream_mode: str
    warehouse_mode: str
    kafka_bootstrap_servers: str
    tx_topic: str
    alerts_topic: str
    dlq_topic: str
    num_partitions: int
    allowed_lateness_seconds: int
    velocity_window_seconds: int
    velocity_max_tx: int
    high_amount_usd_threshold: float
    impossible_travel_seconds: int
    max_event_bytes: int
    delta_ledger_dir: Path
    warehouse_db_path: Path
    quarantine_dir: Path
    project_root: Path
    bq_project_id: str = "enterprise-fintech-prod"
    bq_dataset: str = "fintech_realtime"
    bq_location: str = "US"
    redshift_schema: str = "fintech_realtime"
    redshift_host: str = ""
    redshift_port: int = 5439
    redshift_db: str = "fintech"
    redshift_user: str = ""
    redshift_password: str = ""
    default_events_count: int = 2000
    kafka_group_id: str = ""
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: str = ""
    kafka_sasl_username: str = ""
    kafka_sasl_password: str = ""
    kafka_ssl_ca_location: str = ""
    connect_timeout_ms: int = 5000
    poll_timeout_seconds: float = 1.0
    max_future_skew_seconds: int = 300

    def __post_init__(self) -> None:
        if self.stream_mode not in VALID_STREAM_MODES:
            raise ValueError(f"STREAM_MODE inválido: '{self.stream_mode}'")
        if self.warehouse_mode not in VALID_WAREHOUSE_MODES:
            raise ValueError(f"WAREHOUSE_MODE inválido: '{self.warehouse_mode}'")
        if not (1 <= self.num_partitions <= 128):
            raise ValueError(f"NUM_PARTITIONS fuera de rango [1, 128]: {self.num_partitions}")
        if not (1 <= self.allowed_lateness_seconds <= 3600):
            raise ValueError(f"ALLOWED_LATENESS_SECONDS inválido: {self.allowed_lateness_seconds}")
        if not (5 <= self.velocity_window_seconds <= 3600):
            raise ValueError(f"VELOCITY_WINDOW_SECONDS inválido: {self.velocity_window_seconds}")
        if not (2 <= self.velocity_max_tx <= 100):
            raise ValueError(f"VELOCITY_MAX_TX inválido: {self.velocity_max_tx}")
        if not (100.0 <= self.high_amount_usd_threshold <= 500_000.0):
            raise ValueError(f"HIGH_AMOUNT_USD_THRESHOLD inválido: {self.high_amount_usd_threshold}")
        if not (1 <= self.impossible_travel_seconds <= 86_400):
            raise ValueError(f"IMPOSSIBLE_TRAVEL_SECONDS inválido: {self.impossible_travel_seconds}")
        if not (1024 <= self.max_event_bytes <= 1_048_576):
            raise ValueError(f"MAX_EVENT_BYTES inválido: {self.max_event_bytes}")
        if not SAFE_BOOTSTRAP_RE.match(self.kafka_bootstrap_servers):
            raise ValueError(f"KAFKA_BOOTSTRAP_SERVERS inválido (CWE-20): '{self.kafka_bootstrap_servers}'")
        if self.kafka_security_protocol not in VALID_KAFKA_SECURITY_PROTOCOLS:
            raise ValueError(f"KAFKA_SECURITY_PROTOCOL inválido: '{self.kafka_security_protocol}'")
        if not (500 <= self.connect_timeout_ms <= 60_000):
            raise ValueError(f"KAFKA_CONNECT_TIMEOUT_MS inválido: {self.connect_timeout_ms}")
        if not (0.05 <= self.poll_timeout_seconds <= 60.0):
            raise ValueError(f"KAFKA_POLL_TIMEOUT_SECONDS inválido: {self.poll_timeout_seconds}")
        if not (0 <= self.max_future_skew_seconds <= 86_400):
            raise ValueError(f"MAX_FUTURE_SKEW_SECONDS inválido: {self.max_future_skew_seconds}")
        if not (1 <= self.redshift_port <= 65_535):
            raise ValueError(f"REDSHIFT_PORT fuera de rango [1, 65535]: {self.redshift_port}")
        if not GCP_PROJECT_RE.match(self.bq_project_id):
            raise ValueError(f"BQ_PROJECT_ID inválido (CWE-20): '{self.bq_project_id}'")
        if not BQ_LOCATION_RE.match(self.bq_location):
            raise ValueError(f"BQ_LOCATION inválido (CWE-20): '{self.bq_location}'")
        if not SAFE_SQL_IDENT_RE.match(self.bq_dataset):
            raise ValueError(f"BQ_DATASET inválido (CWE-89): '{self.bq_dataset}'")
        if not SAFE_SQL_IDENT_RE.match(self.redshift_schema):
            raise ValueError(f"REDSHIFT_SCHEMA inválido (CWE-89): '{self.redshift_schema}'")


def _resolve(env_name: str, rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> FintechConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    return FintechConfig(
        stream_mode=os.getenv("STREAM_MODE", "memory").strip().lower(),
        warehouse_mode=os.getenv("WAREHOUSE_MODE", "sqlite").strip().lower(),
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092").strip(),
        tx_topic=os.getenv("TX_TOPIC", "fintech.transactions.raw").strip(),
        alerts_topic=os.getenv("ALERTS_TOPIC", "fintech.fraud.alerts").strip(),
        dlq_topic=os.getenv("DLQ_TOPIC", "fintech.transactions.dlq").strip(),
        num_partitions=int(os.getenv("NUM_PARTITIONS", "6")),
        allowed_lateness_seconds=int(os.getenv("ALLOWED_LATENESS_SECONDS", "30")),
        velocity_window_seconds=int(os.getenv("VELOCITY_WINDOW_SECONDS", "60")),
        velocity_max_tx=int(os.getenv("VELOCITY_MAX_TX", "4")),
        high_amount_usd_threshold=float(os.getenv("HIGH_AMOUNT_USD_THRESHOLD", "5000.0")),
        impossible_travel_seconds=int(os.getenv("IMPOSSIBLE_TRAVEL_SECONDS", "180")),
        max_event_bytes=int(os.getenv("MAX_EVENT_BYTES", "32768")),
        delta_ledger_dir=_resolve("DELTA_LEDGER_DIR", "data/delta_ledger", root),
        warehouse_db_path=_resolve("WAREHOUSE_DB_PATH", "data/warehouse/fintech_serving.db", root),
        quarantine_dir=_resolve("QUARANTINE_DIR", "data/quarantine", root),
        project_root=root,
        bq_project_id=os.getenv("BQ_PROJECT_ID", "enterprise-fintech-prod").strip(),
        bq_dataset=os.getenv("BQ_DATASET", "fintech_realtime").strip(),
        bq_location=os.getenv("BQ_LOCATION", "US").strip(),
        redshift_schema=os.getenv("REDSHIFT_SCHEMA", "fintech_realtime").strip(),
        redshift_host=os.getenv("REDSHIFT_HOST", "").strip(),
        redshift_port=int(os.getenv("REDSHIFT_PORT", "5439")),
        redshift_db=os.getenv("REDSHIFT_DB", "fintech").strip(),
        redshift_user=os.getenv("REDSHIFT_USER", "").strip(),
        redshift_password=os.getenv("REDSHIFT_PASSWORD", ""),
        default_events_count=int(os.getenv("DEFAULT_EVENTS_COUNT", "2000")),
        kafka_group_id=os.getenv("KAFKA_GROUP_ID", "").strip(),
        kafka_security_protocol=os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip().upper(),
        kafka_sasl_mechanism=os.getenv("KAFKA_SASL_MECHANISM", "").strip().upper(),
        kafka_sasl_username=os.getenv("KAFKA_SASL_USERNAME", "").strip(),
        kafka_sasl_password=os.getenv("KAFKA_SASL_PASSWORD", ""),
        kafka_ssl_ca_location=os.getenv("KAFKA_SSL_CA_LOCATION", "").strip(),
        connect_timeout_ms=int(os.getenv("KAFKA_CONNECT_TIMEOUT_MS", "5000")),
        poll_timeout_seconds=float(os.getenv("KAFKA_POLL_TIMEOUT_SECONDS", "1.0")),
        max_future_skew_seconds=int(os.getenv("MAX_FUTURE_SKEW_SECONDS", "300")),
    )
