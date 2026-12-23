"""Configuración centralizada endurecida (OWASP A02/A04/A10)."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv
from psycopg.conninfo import make_conninfo

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ALLOWED_SSLMODES: frozenset[str] = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
)
GCP_PROJECT_ID_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
BQ_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")


@dataclass(frozen=True)
class PostgresConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)
    sslmode: str = "prefer"
    sslrootcert: str | None = None
    connect_timeout: int = 10
    statement_timeout_ms: int = 60000
    lock_timeout_ms: int = 10000
    max_retries: int = 3
    retry_delay_seconds: float = 1.0

    def __post_init__(self) -> None:
        if not (1 <= self.port <= 65535):
            raise ValueError(f"POSTGRES_PORT inválido: {self.port}")
        if self.sslmode not in ALLOWED_SSLMODES:
            raise ValueError(f"POSTGRES_SSLMODE inválido: '{self.sslmode}'")

    @property
    def dsn(self) -> str:
        params: dict[str, object] = {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
            "connect_timeout": self.connect_timeout,
            "options": f"-c lock_timeout={self.lock_timeout_ms} -c statement_timeout={self.statement_timeout_ms}",
        }
        if self.host.startswith("/"):
            params["sslmode"] = "disable"
        else:
            params["sslmode"] = self.sslmode
            if self.sslrootcert:
                params["sslrootcert"] = self.sslrootcert
        return make_conninfo(**params)


@dataclass(frozen=True)
class BigQueryConfig:
    enabled: bool = False
    project_id: str = "my-gcp-project-id"
    dataset: str = "multi_api_ingestion"
    table: str = "unified_api_metrics"
    location: str = "US"

    def __post_init__(self) -> None:
        if not GCP_PROJECT_ID_RE.match(self.project_id):
            raise ValueError(f"GCP_PROJECT_ID inválido: '{self.project_id}'")
        for fname, val in (("BQ_DATASET", self.dataset), ("BQ_TABLE", self.table)):
            if not BQ_IDENTIFIER_RE.match(val):
                raise ValueError(f"{fname} inválido: '{val}'")
        if not self.location or not re.match(r"^[A-Za-z0-9_-]{2,40}$", self.location):
            raise ValueError(f"BQ_LOCATION/GCP_LOCATION inválido: '{self.location}'")


@dataclass(frozen=True)
class APICredentials:
    weather_api_key: str = field(default="", repr=False)
    fx_api_key: str = field(default="", repr=False)
    catalog_api_key: str = field(default="", repr=False)


@dataclass(frozen=True)
class HTTPResilienceConfig:
    allowed_hosts: frozenset[str]
    timeout_seconds: float = 10.0
    max_retries: int = 3
    backoff_seconds: float = 1.0
    min_interval_seconds: float = 0.25
    max_pages: int = 5
    max_response_bytes: int = 5 * 1024 * 1024

    def __post_init__(self) -> None:
        if self.timeout_seconds <= 0:
            raise ValueError("HTTP_TIMEOUT_SECONDS debe ser > 0.")
        if self.max_retries < 1:
            raise ValueError("HTTP_MAX_RETRIES debe ser >= 1.")
        if self.max_pages < 1:
            raise ValueError("HTTP_MAX_PAGES debe ser >= 1.")
        if self.max_response_bytes <= 0:
            raise ValueError("HTTP_MAX_RESPONSE_BYTES debe ser > 0.")


@dataclass(frozen=True)
class IngestionConfig:
    storage_backend: str  # "sqlite" o "postgres"
    postgres: PostgresConfig
    bigquery: BigQueryConfig
    credentials: APICredentials
    http: HTTPResilienceConfig
    weather_url: str
    fx_url: str
    catalog_url: str
    sqlite_db_path: Path
    sample_responses_dir: Path
    quarantine_dir: Path
    sql_dir: Path
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        if self.storage_backend not in {"sqlite", "postgres"}:
            raise ValueError(
                f"STORAGE_BACKEND inválido: '{self.storage_backend}'. Use 'sqlite' o 'postgres'."
            )


def _resolve(raw: str, base: Path) -> Path:
    p = Path(raw)
    return p if p.is_absolute() else (base / p).resolve()


def load_config(env_file: Path | None = None) -> IngestionConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    hosts_raw = os.getenv(
        "ALLOWED_API_HOSTS",
        "api.open-meteo.com,api.frankfurter.dev,dummyjson.com",
    )
    allowed_hosts = frozenset(h.strip().lower() for h in hosts_raw.split(",") if h.strip())

    return IngestionConfig(
        storage_backend=os.getenv("STORAGE_BACKEND", "sqlite").strip().lower(),
        postgres=PostgresConfig(
            host=os.getenv("POSTGRES_HOST", "localhost").strip(),
            port=int(os.getenv("POSTGRES_PORT", "5434")),
            dbname=os.getenv("POSTGRES_DB", "multi_api_db").strip(),
            user=os.getenv("POSTGRES_USER", "api_user").strip(),
            password=os.getenv("POSTGRES_PASSWORD", ""),
            sslmode=os.getenv("POSTGRES_SSLMODE", "prefer").strip().lower(),
            sslrootcert=(os.getenv("POSTGRES_SSLROOTCERT", "").strip() or None),
            connect_timeout=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "10")),
            statement_timeout_ms=int(os.getenv("POSTGRES_STATEMENT_TIMEOUT_MS", "60000")),
            lock_timeout_ms=int(os.getenv("POSTGRES_LOCK_TIMEOUT_MS", "10000")),
            max_retries=int(os.getenv("DB_MAX_RETRIES", "3")),
            retry_delay_seconds=float(os.getenv("DB_RETRY_DELAY_SECONDS", "1")),
        ),
        bigquery=BigQueryConfig(
            enabled=os.getenv("ENABLE_BIGQUERY", "false").strip().lower() == "true",
            project_id=os.getenv("GCP_PROJECT_ID", "my-gcp-project-id").strip(),
            dataset=os.getenv("BQ_DATASET", "multi_api_ingestion").strip(),
            table=os.getenv("BQ_TABLE", "unified_api_metrics").strip(),
            location=(os.getenv("GCP_LOCATION") or os.getenv("BQ_LOCATION") or "US").strip(),
        ),
        credentials=APICredentials(
            weather_api_key=os.getenv("WEATHER_API_KEY", ""),
            fx_api_key=os.getenv("FX_API_KEY", ""),
            catalog_api_key=os.getenv("CATALOG_API_KEY", ""),
        ),
        http=HTTPResilienceConfig(
            allowed_hosts=allowed_hosts,
            timeout_seconds=float(os.getenv("HTTP_TIMEOUT_SECONDS", "10")),
            max_retries=int(os.getenv("HTTP_MAX_RETRIES", "3")),
            backoff_seconds=float(os.getenv("HTTP_BACKOFF_SECONDS", "1.0")),
            min_interval_seconds=float(os.getenv("HTTP_MIN_INTERVAL_SECONDS", "0.25")),
            max_pages=int(os.getenv("HTTP_MAX_PAGES", "5")),
            max_response_bytes=int(os.getenv("HTTP_MAX_RESPONSE_BYTES", str(5 * 1024 * 1024))),
        ),
        weather_url=os.getenv("WEATHER_API_URL", "https://api.open-meteo.com/v1/forecast").strip(),
        fx_url=os.getenv("FX_API_URL", "https://api.frankfurter.dev/v1/latest").strip(),
        catalog_url=os.getenv("CATALOG_API_URL", "https://dummyjson.com/products").strip(),
        sqlite_db_path=_resolve(os.getenv("SQLITE_DB_PATH", "data/multi_api_local.db"), PROJECT_ROOT),
        sample_responses_dir=(PROJECT_ROOT / "data" / "sample_responses").resolve(),
        quarantine_dir=_resolve(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        sql_dir=(PROJECT_ROOT / "sql").resolve(),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
