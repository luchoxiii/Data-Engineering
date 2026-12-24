"""Configuración tipada del orquestador DataOps con validación estricta de límites."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

from .security import validate_webhook_url

def _detect_project_root() -> Path:
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "pyproject.toml").exists():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "pyproject.toml").exists():
        return cwd
    return candidate


PROJECT_ROOT = _detect_project_root()
VALID_DB_BACKENDS = frozenset({"sqlite", "postgres"})


@dataclass(frozen=True)
class PostgresConfig:
    host: str = "127.0.0.1"
    port: int = 5432
    database: str = "retail_dataops"
    user: str = "dataops_user"
    password: str = ""
    sslmode: str = "prefer"
    sslrootcert: str = ""
    connect_timeout: int = 10


@dataclass(frozen=True)
class DataOpsConfig:
    db_backend: str
    local_db_path: Path
    postgres: PostgresConfig
    source_data_dir: Path
    quarantine_dir: Path
    project_root: Path
    max_input_file_mb: int = 50
    max_retries: int = 2
    retry_backoff_ms: int = 50
    task_timeout_seconds: float = 30.0
    sla_seconds: float = 60.0
    error_rate_alert_threshold: float = 0.15
    alert_webhook_url: str = ""

    def __post_init__(self) -> None:
        if self.alert_webhook_url:
            validate_webhook_url(self.alert_webhook_url)


def _parse_int(name: str, default: int, min_val: int, max_val: int) -> int:
    raw = os.getenv(name)
    val = default if raw is None or raw.strip() == "" else int(raw)
    if not (min_val <= val <= max_val):
        raise ValueError(f"{name}={val} fuera de rango permitido [{min_val}, {max_val}].")
    return val


def _parse_float(name: str, default: float, min_val: float, max_val: float) -> float:
    raw = os.getenv(name)
    val = default if raw is None or raw.strip() == "" else float(raw)
    if not (min_val <= val <= max_val):
        raise ValueError(f"{name}={val} fuera de rango permitido [{min_val}, {max_val}].")
    return val


def _resolve_path(env_name: str, default_rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    path = Path(raw) if raw else (root / default_rel)
    return path if path.is_absolute() else (root / path).resolve()


def load_config(project_root: Path | None = None) -> DataOpsConfig:
    """Carga configuración desde variables de entorno y `.env` sin sobrescribir env explícitas."""
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    db_backend = os.getenv("DB_BACKEND", "sqlite").strip().lower()
    if db_backend not in VALID_DB_BACKENDS:
        raise ValueError(f"DB_BACKEND inválido: '{db_backend}'. Permitidos: {sorted(VALID_DB_BACKENDS)}")

    pg = PostgresConfig(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1").strip(),
        port=_parse_int("POSTGRES_PORT", 5432, 1, 65535),
        database=os.getenv("POSTGRES_DB", "retail_dataops").strip(),
        user=os.getenv("POSTGRES_USER", "dataops_user").strip(),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        sslmode=os.getenv("POSTGRES_SSLMODE", "prefer").strip(),
        sslrootcert=os.getenv("POSTGRES_SSLROOTCERT", "").strip(),
        connect_timeout=_parse_int("POSTGRES_CONNECT_TIMEOUT", 10, 1, 120),
    )

    return DataOpsConfig(
        db_backend=db_backend,
        local_db_path=_resolve_path("LOCAL_DB_PATH", "data/warehouse/dataops_local.db", root),
        postgres=pg,
        source_data_dir=_resolve_path("SOURCE_DATA_DIR", "data/source", root),
        quarantine_dir=_resolve_path("QUARANTINE_DIR", "data/quarantine", root),
        project_root=root,
        max_input_file_mb=_parse_int("MAX_INPUT_FILE_MB", 50, 1, 2048),
        max_retries=_parse_int("DAG_MAX_RETRIES", 2, 0, 10),
        retry_backoff_ms=_parse_int("DAG_RETRY_BACKOFF_MS", 50, 0, 30_000),
        task_timeout_seconds=_parse_float("DAG_TASK_TIMEOUT_SECONDS", 30.0, 0.05, 3600.0),
        sla_seconds=_parse_float("DAG_SLA_SECONDS", 60.0, 0.1, 86400.0),
        error_rate_alert_threshold=_parse_float("ERROR_RATE_ALERT_THRESHOLD", 0.15, 0.0, 1.0),
        alert_webhook_url=validate_webhook_url(os.getenv("ALERT_WEBHOOK_URL", "")),
    )
