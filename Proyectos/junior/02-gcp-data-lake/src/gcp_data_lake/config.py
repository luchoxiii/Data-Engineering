"""Configuración centralizada del Data Lake cargada desde variables de entorno."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class GCPConfig:
    project_id: str
    location: str
    bucket_name: str
    bq_dataset: str
    bq_table: str
    bq_external_table: str


@dataclass(frozen=True)
class DataLakeConfig:
    storage_mode: str  # "local" o "gcs"
    gcp: GCPConfig
    source_data_dir: Path
    local_lake_dir: Path
    quarantine_dir: Path
    raw_prefix: str = "raw"
    processed_prefix: str = "processed"
    parquet_compression: str = "snappy"
    log_level: str = "INFO"


def _resolve_path(raw_value: str, base_dir: Path) -> Path:
    path = Path(raw_value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(env_file: Path | None = None) -> DataLakeConfig:
    """Carga configuración desde `.env` (si existe) y variables de entorno."""
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    storage_mode = os.getenv("STORAGE_MODE", "local").strip().lower()
    if storage_mode not in {"local", "gcs"}:
        raise ValueError(f"STORAGE_MODE inválido: '{storage_mode}'. Use 'local' o 'gcs'.")

    gcp = GCPConfig(
        project_id=os.getenv("GCP_PROJECT_ID", "my-gcp-project-id"),
        location=os.getenv("GCP_LOCATION", "US"),
        bucket_name=os.getenv("GCS_BUCKET_NAME", "my-retail-datalake-bucket"),
        bq_dataset=os.getenv("BQ_DATASET", "retail_datalake"),
        bq_table=os.getenv("BQ_TABLE", "orders_processed"),
        bq_external_table=os.getenv("BQ_EXTERNAL_TABLE", "orders_external"),
    )

    return DataLakeConfig(
        storage_mode=storage_mode,
        gcp=gcp,
        source_data_dir=_resolve_path(os.getenv("SOURCE_DATA_DIR", "data/source"), PROJECT_ROOT),
        local_lake_dir=_resolve_path(os.getenv("LOCAL_LAKE_DIR", "data/lake"), PROJECT_ROOT),
        quarantine_dir=_resolve_path(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        raw_prefix=os.getenv("RAW_PREFIX", "raw").strip("/"),
        processed_prefix=os.getenv("PROCESSED_PREFIX", "processed").strip("/"),
        parquet_compression=os.getenv("PARQUET_COMPRESSION", "snappy").strip().lower(),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )
