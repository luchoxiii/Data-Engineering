"""Configuración centralizada del pipeline cargada desde variables de entorno."""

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
class DatabaseConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str = field(repr=False)
    sslmode: str = "prefer"
    sslrootcert: str | None = None
    connect_timeout: int = 10
    max_retries: int = 3
    retry_delay_seconds: float = 2.0

    def __post_init__(self) -> None:
        if not (1 <= self.port <= 65535):
            raise ValueError(f"POSTGRES_PORT fuera de rango válido (1-65535): {self.port}")
        if self.sslmode not in ALLOWED_SSLMODES:
            raise ValueError(
                f"POSTGRES_SSLMODE inválido: '{self.sslmode}'. Permitidos: {sorted(ALLOWED_SSLMODES)}"
            )
        if self.connect_timeout <= 0:
            raise ValueError("POSTGRES_CONNECT_TIMEOUT debe ser mayor a 0.")

    @property
    def dsn(self) -> str:
        """Construye un conninfo seguro escapando valores con psycopg (compatible con Cloud SQL Unix sockets y TLS)."""
        params: dict[str, object] = {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": self.password,
            "connect_timeout": self.connect_timeout,
        }
        # En GCP Cloud Run Jobs con Cloud SQL Auth Proxy, host es un socket Unix (/cloudsql/...) que ya usa mTLS;
        # psycopg rechaza sslmode=require/verify-full sobre sockets Unix.
        if self.host.startswith("/"):
            params["sslmode"] = "disable"
        else:
            params["sslmode"] = self.sslmode
            if self.sslrootcert:
                params["sslrootcert"] = self.sslrootcert
        return make_conninfo(**params)


@dataclass(frozen=True)
class PipelineConfig:
    db: DatabaseConfig
    raw_data_dir: Path
    quarantine_dir: Path
    schema_sql_path: Path
    log_level: str = "INFO"
    load_batch_size: int = 500
    max_input_file_mb: int = 100


def _resolve_path(raw_value: str, base_dir: Path) -> Path:
    path = Path(raw_value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(env_file: Path | None = None) -> PipelineConfig:
    """Carga la configuración desde `.env` (si existe) y variables de entorno.

    No define contraseñas hardcodeadas por defecto (OWASP A02 / CWE-798):
    `POSTGRES_PASSWORD` debe definirse en `.env` o variables de entorno al cargar en BD.
    """
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    db_config = DatabaseConfig(
        host=os.getenv("POSTGRES_HOST", "localhost").strip(),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "retail_db").strip(),
        user=os.getenv("POSTGRES_USER", "retail_user").strip(),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        sslmode=os.getenv("POSTGRES_SSLMODE", "prefer").strip().lower(),
        sslrootcert=(os.getenv("POSTGRES_SSLROOTCERT", "").strip() or None),
        connect_timeout=int(os.getenv("POSTGRES_CONNECT_TIMEOUT", "10")),
        max_retries=int(os.getenv("DB_MAX_RETRIES", "3")),
        retry_delay_seconds=float(os.getenv("DB_RETRY_DELAY_SECONDS", "2")),
    )

    raw_dir = _resolve_path(os.getenv("RAW_DATA_DIR", "data/raw"), PROJECT_ROOT)
    quarantine_dir = _resolve_path(
        os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT
    )
    schema_path = (PROJECT_ROOT / "sql" / "01_schema.sql").resolve()

    return PipelineConfig(
        db=db_config,
        raw_data_dir=raw_dir,
        quarantine_dir=quarantine_dir,
        schema_sql_path=schema_path,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        load_batch_size=int(os.getenv("LOAD_BATCH_SIZE", "500")),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
    )
