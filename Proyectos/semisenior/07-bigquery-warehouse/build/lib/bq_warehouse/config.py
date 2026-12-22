"""Configuración centralizada endurecida (OWASP A02/A03/A04) para BigQuery + dbt."""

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
GCP_PROJECT_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
GCS_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")
BQ_DATASET_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{1,62}$")
BQ_LOCATION_RE = re.compile(r"^[A-Za-z0-9_-]{2,32}$")


@dataclass(frozen=True)
class BigQueryConfig:
    project_id: str = "demo-retail-bq-07"
    bucket_name: str = "demo-retail-bq-07-landing"
    location: str = "US"
    raw_dataset: str = "raw_retail"
    staging_dataset: str = "staging_retail"
    marts_dataset: str = "marts_retail"

    def __post_init__(self) -> None:
        if not GCP_PROJECT_RE.match(self.project_id):
            raise ValueError(f"GCP_PROJECT_ID inválido: '{self.project_id}'")
        if not GCS_BUCKET_RE.match(self.bucket_name):
            raise ValueError(f"GCS_BUCKET_NAME inválido: '{self.bucket_name}'")
        if not BQ_LOCATION_RE.match(self.location):
            raise ValueError(f"BQ_LOCATION inválido: '{self.location}'")
        for env_name, val in (
            ("BQ_RAW_DATASET", self.raw_dataset),
            ("BQ_STAGING_DATASET", self.staging_dataset),
            ("BQ_MARTS_DATASET", self.marts_dataset),
        ):
            if not BQ_DATASET_RE.match(val):
                raise ValueError(f"{env_name} inválido para BigQuery: '{val}'")


@dataclass(frozen=True)
class WarehouseConfig:
    execution_mode: str
    bigquery: BigQueryConfig
    source_data_dir: Path
    warehouse_db_path: Path
    parquet_marts_dir: Path
    quarantine_dir: Path
    dbt_project_dir: Path
    project_root: Path
    log_level: str = "INFO"
    max_input_file_mb: int = 100

    def __post_init__(self) -> None:
        if self.execution_mode not in {"local", "bigquery"}:
            raise ValueError(
                f"EXECUTION_MODE inválido: '{self.execution_mode}'. Usa 'local' o 'bigquery'."
            )
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")


def _resolve(raw: str, base: Path) -> Path:
    path = Path(raw)
    return path if path.is_absolute() else (base / path).resolve()


def load_config(env_file: Path | None = None) -> WarehouseConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    return WarehouseConfig(
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        bigquery=BigQueryConfig(
            project_id=os.getenv("GCP_PROJECT_ID", "demo-retail-bq-07").strip(),
            bucket_name=os.getenv("GCS_BUCKET_NAME", "demo-retail-bq-07-landing").strip(),
            location=os.getenv("BQ_LOCATION", "US").strip(),
            raw_dataset=os.getenv("BQ_RAW_DATASET", "raw_retail").strip(),
            staging_dataset=os.getenv("BQ_STAGING_DATASET", "staging_retail").strip(),
            marts_dataset=os.getenv("BQ_MARTS_DATASET", "marts_retail").strip(),
        ),
        source_data_dir=_resolve(os.getenv("SOURCE_DATA_DIR", "data/source"), PROJECT_ROOT),
        warehouse_db_path=_resolve(
            os.getenv("WAREHOUSE_DB_PATH", "data/warehouse/bq_warehouse_local.db"), PROJECT_ROOT
        ),
        parquet_marts_dir=_resolve(
            os.getenv("PARQUET_MARTS_DIR", "data/marts_parquet"), PROJECT_ROOT
        ),
        quarantine_dir=_resolve(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        dbt_project_dir=_resolve(os.getenv("DBT_PROJECT_DIR", "dbt"), PROJECT_ROOT),
        project_root=PROJECT_ROOT,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
    )
