"""Configuración centralizada con validación estricta de identificadores (OWASP A02/A03)."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

STORAGE_ACCOUNT_RE = re.compile(r"^[a-z0-9]{3,24}$")
CONTAINER_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$")
SQL_SERVER_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{2,120}$")
SQL_DB_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
ALLOWED_AUTH_MODES: frozenset[str] = frozenset({"managed_identity", "default_azure_credential"})


@dataclass(frozen=True)
class AzureConfig:
    storage_account: str
    storage_container: str
    sql_server: str
    sql_database: str
    sql_auth_mode: str = "managed_identity"

    def __post_init__(self) -> None:
        if not STORAGE_ACCOUNT_RE.match(self.storage_account):
            raise ValueError(f"AZURE_STORAGE_ACCOUNT inválido: '{self.storage_account}'")
        if not CONTAINER_RE.match(self.storage_container) or "--" in self.storage_container:
            raise ValueError(f"AZURE_STORAGE_CONTAINER inválido: '{self.storage_container}'")
        if not SQL_SERVER_RE.match(self.sql_server):
            raise ValueError(f"AZURE_SQL_SERVER inválido: '{self.sql_server}'")
        if not SQL_DB_RE.match(self.sql_database):
            raise ValueError(f"AZURE_SQL_DATABASE inválido: '{self.sql_database}'")
        if self.sql_auth_mode not in ALLOWED_AUTH_MODES:
            raise ValueError(
                f"AZURE_SQL_AUTH_MODE inválido: '{self.sql_auth_mode}'. "
                f"Permitidos: {sorted(ALLOWED_AUTH_MODES)}"
            )


@dataclass(frozen=True)
class ADFPipelineConfig:
    execution_mode: str  # "local" o "azure"
    azure: AzureConfig
    adf_dir: Path
    source_data_dir: Path
    local_adls_dir: Path
    local_sqlite_path: Path
    quarantine_dir: Path
    log_level: str = "INFO"
    max_input_file_mb: int = 100

    def __post_init__(self) -> None:
        if self.execution_mode not in {"local", "azure"}:
            raise ValueError(
                f"EXECUTION_MODE inválido: '{self.execution_mode}'. Use 'local' o 'azure'."
            )
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")


def _resolve_path(raw_value: str, base_dir: Path) -> Path:
    path = Path(raw_value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(env_file: Path | None = None) -> ADFPipelineConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    azure = AzureConfig(
        storage_account=os.getenv("AZURE_STORAGE_ACCOUNT", "stretailadfdev01").strip().lower(),
        storage_container=os.getenv("AZURE_STORAGE_CONTAINER", "datalake").strip().lower(),
        sql_server=os.getenv("AZURE_SQL_SERVER", "sql-retail-adf-dev.database.windows.net").strip().lower(),
        sql_database=os.getenv("AZURE_SQL_DATABASE", "sqldb-retail-dw").strip(),
        sql_auth_mode=os.getenv("AZURE_SQL_AUTH_MODE", "managed_identity").strip().lower(),
    )

    return ADFPipelineConfig(
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        azure=azure,
        adf_dir=(PROJECT_ROOT / "adf").resolve(),
        source_data_dir=_resolve_path(os.getenv("SOURCE_DATA_DIR", "data/source"), PROJECT_ROOT),
        local_adls_dir=_resolve_path(os.getenv("LOCAL_ADLS_DIR", "data/adls_gen2"), PROJECT_ROOT),
        local_sqlite_path=_resolve_path(
            os.getenv("LOCAL_SQLITE_PATH", "data/azure_sql_local.db"), PROJECT_ROOT
        ),
        quarantine_dir=_resolve_path(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
    )
