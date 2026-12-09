"""Configuración centralizada endurecida (OWASP A02/A04) para el Data Warehouse."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv
from psycopg.conninfo import make_conninfo

PROJECT_ROOT = Path(__file__).resolve().parents[2]
ALLOWED_SSLMODES: frozenset[str] = frozenset(
    {"disable", "allow", "prefer", "require", "verify-ca", "verify-full"}
)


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
            raise ValueError(f"POSTGRES_PORT fuera de rango (1-65535): {self.port}")
        if self.sslmode not in ALLOWED_SSLMODES:
            raise ValueError(f"POSTGRES_SSLMODE inválido: '{self.sslmode}'")
        if self.connect_timeout <= 0:
            raise ValueError("POSTGRES_CONNECT_TIMEOUT debe ser mayor a 0.")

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
        # En GCP Cloud Run + Cloud SQL Auth Proxy (/cloudsql/...), psycopg rechaza sslmode=require sobre sockets Unix
        if self.host.startswith("/"):
            params["sslmode"] = "disable"
        else:
            params["sslmode"] = self.sslmode
            if self.sslrootcert:
                params["sslrootcert"] = self.sslrootcert
        return make_conninfo(**params)


@dataclass(frozen=True)
class WarehouseConfig:
    db_backend: str  # "sqlite" o "postgres"
    postgres: PostgresConfig
    sqlite_db_path: Path
    operational_data_dir: Path
    quarantine_dir: Path
    sql_dir: Path
    log_level: str = "INFO"
    max_input_file_mb: int = 100

    def __post_init__(self) -> None:
        if self.db_backend not in {"sqlite", "postgres"}:
            raise ValueError(f"DB_BACKEND inválido: '{self.db_backend}'. Use 'sqlite' o 'postgres'.")
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")


def _resolve_path(raw: str, base: Path) -> Path:
    p = Path(raw)
    return p if p.is_absolute() else (base / p).resolve()


def load_config(env_file: Path | None = None) -> WarehouseConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    pg = PostgresConfig(
        host=os.getenv("POSTGRES_HOST", "localhost").strip(),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        dbname=os.getenv("POSTGRES_DB", "retail_dw").strip(),
        user=os.getenv("POSTGRES_USER", "dw_user").strip(),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        sslmode=os.getenv("POSTGRES_SSLMODE", "prefer").strip().lower(),
        sslrootcert=(os.getenv("POSTGRES_SSLROOTCERT", "").strip() or None),
        connect_timeout=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "10")),
        statement_timeout_ms=int(os.getenv("POSTGRES_STATEMENT_TIMEOUT_MS", "60000")),
        lock_timeout_ms=int(os.getenv("POSTGRES_LOCK_TIMEOUT_MS", "10000")),
        max_retries=int(os.getenv("DB_MAX_RETRIES", "3")),
        retry_delay_seconds=float(os.getenv("DB_RETRY_DELAY_SECONDS", "1")),
    )

    return WarehouseConfig(
        db_backend=os.getenv("DB_BACKEND", "sqlite").strip().lower(),
        postgres=pg,
        sqlite_db_path=_resolve_path(os.getenv("SQLITE_DB_PATH", "data/retail_dw_local.db"), PROJECT_ROOT),
        operational_data_dir=_resolve_path(
            os.getenv("OPERATIONAL_DATA_DIR", "data/operational"), PROJECT_ROOT
        ),
        quarantine_dir=_resolve_path(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        sql_dir=(PROJECT_ROOT / "sql").resolve(),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
    )
