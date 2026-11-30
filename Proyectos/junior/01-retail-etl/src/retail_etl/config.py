"""Configuración centralizada del pipeline cargada desde variables de entorno."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class DatabaseConfig:
    host: str
    port: int
    dbname: str
    user: str
    password: str
    max_retries: int = 3
    retry_delay_seconds: float = 2.0

    @property
    def dsn(self) -> str:
        return (
            f"host={self.host} port={self.port} dbname={self.dbname} "
            f"user={self.user} password={self.password}"
        )


@dataclass(frozen=True)
class PipelineConfig:
    db: DatabaseConfig
    raw_data_dir: Path
    quarantine_dir: Path
    schema_sql_path: Path
    log_level: str = "INFO"
    load_batch_size: int = 500


def _resolve_path(raw_value: str, base_dir: Path) -> Path:
    path = Path(raw_value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(env_file: Path | None = None) -> PipelineConfig:
    """Carga la configuración desde `.env` (si existe) y variables de entorno."""
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    db_config = DatabaseConfig(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "retail_db"),
        user=os.getenv("POSTGRES_USER", "retail_user"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me_local_only"),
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
    )
