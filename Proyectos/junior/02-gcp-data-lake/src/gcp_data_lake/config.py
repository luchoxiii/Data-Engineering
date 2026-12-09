"""Configuración centralizada del Data Lake cargada desde variables de entorno."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

GCP_PROJECT_ID_RE = re.compile(r"^[a-z][a-z0-9-]{4,28}[a-z0-9]$")
GCS_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$")
BQ_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,127}$")
ALLOWED_COMPRESSIONS: frozenset[str] = frozenset({"snappy", "gzip", "zstd", "none"})


@dataclass(frozen=True)
class GCPConfig:
    project_id: str
    location: str
    bucket_name: str
    bq_dataset: str
    bq_table: str
    bq_external_table: str

    def __post_init__(self) -> None:
        if not GCP_PROJECT_ID_RE.match(self.project_id):
            raise ValueError(f"GCP_PROJECT_ID inválido: '{self.project_id}'")
        if not GCS_BUCKET_RE.match(self.bucket_name) or ".." in self.bucket_name:
            raise ValueError(f"GCS_BUCKET_NAME inválido: '{self.bucket_name}'")
        for field_name, val in (
            ("BQ_DATASET", self.bq_dataset),
            ("BQ_TABLE", self.bq_table),
            ("BQ_EXTERNAL_TABLE", self.bq_external_table),
        ):
            if not BQ_IDENTIFIER_RE.match(val):
                raise ValueError(f"{field_name} inválido: '{val}'")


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
    max_input_file_mb: int = 100

    def __post_init__(self) -> None:
        if self.storage_mode not in {"local", "gcs"}:
            raise ValueError(
                f"STORAGE_MODE inválido: '{self.storage_mode}'. Use 'local' o 'gcs'."
            )
        if self.parquet_compression not in ALLOWED_COMPRESSIONS:
            raise ValueError(
                f"PARQUET_COMPRESSION inválido: '{self.parquet_compression}'. "
                f"Permitidos: {sorted(ALLOWED_COMPRESSIONS)}"
            )
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")


def _resolve_path(raw_value: str, base_dir: Path) -> Path:
    path = Path(raw_value)
    return path if path.is_absolute() else (base_dir / path).resolve()


def load_config(env_file: Path | None = None) -> DataLakeConfig:
    """Carga configuración desde `.env` (si existe) y variables de entorno."""
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    storage_mode = os.getenv("STORAGE_MODE", "local").strip().lower()

    gcp = GCPConfig(
        project_id=os.getenv("GCP_PROJECT_ID", "my-gcp-project-id").strip(),
        location=(os.getenv("GCP_LOCATION") or os.getenv("BQ_LOCATION") or "US").strip(),
        bucket_name=os.getenv("GCS_BUCKET_NAME", "my-retail-datalake-bucket").strip(),
        bq_dataset=os.getenv("BQ_DATASET", "retail_datalake").strip(),
        bq_table=os.getenv("BQ_TABLE", "orders_processed").strip(),
        bq_external_table=os.getenv("BQ_EXTERNAL_TABLE", "orders_external").strip(),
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
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
    )
