"""Configuración tipada del Lakehouse Empresarial Multi-Cloud."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VALID_MODES = frozenset({"local", "cloud"})
VALID_FORMATS = frozenset({"both", "delta", "iceberg"})


@dataclass(frozen=True)
class CloudEndpointsConfig:
    aws_region: str = "us-east-1"
    aws_s3_bucket: str = "enterprise-lakehouse-aws-raw"
    azure_location: str = "eastus2"
    azure_storage_account: str = "stlakehouseazprod01"
    azure_container: str = "lakehouse"
    gcp_project_id: str = "enterprise-lakehouse-prod"
    gcp_region: str = "us-central1"
    gcp_gcs_bucket: str = "enterprise-lakehouse-gcp-raw"


@dataclass(frozen=True)
class MultiCloudConfig:
    execution_mode: str
    table_format_mode: str
    sources_dir: Path
    lakehouse_root_dir: Path
    catalog_db_path: Path
    quarantine_dir: Path
    project_root: Path
    cloud: CloudEndpointsConfig
    catalog_name: str = "enterprise_multicloud_catalog"
    default_role: str = "data_engineer"
    max_input_file_mb: int = 100

    def __post_init__(self) -> None:
        if self.execution_mode not in VALID_MODES:
            raise ValueError(f"EXECUTION_MODE inválido: '{self.execution_mode}'")
        if self.table_format_mode not in VALID_FORMATS:
            raise ValueError(f"TABLE_FORMAT_MODE inválido: '{self.table_format_mode}'")
        if not (1 <= self.max_input_file_mb <= 4096):
            raise ValueError(f"MAX_INPUT_FILE_MB fuera de rango [1, 4096]: {self.max_input_file_mb}")


def _resolve_path(env_name: str, default_rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / default_rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> MultiCloudConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    max_mb_raw = os.getenv("MAX_INPUT_FILE_MB", "100").strip()
    max_mb = int(max_mb_raw) if max_mb_raw else 100

    cloud = CloudEndpointsConfig(
        aws_region=os.getenv("AWS_REGION", "us-east-1").strip(),
        aws_s3_bucket=os.getenv("AWS_S3_BUCKET", "enterprise-lakehouse-aws-raw").strip(),
        azure_location=os.getenv("AZURE_LOCATION", "eastus2").strip(),
        azure_storage_account=os.getenv("AZURE_STORAGE_ACCOUNT", "stlakehouseazprod01").strip(),
        azure_container=os.getenv("AZURE_CONTAINER", "lakehouse").strip(),
        gcp_project_id=os.getenv("GCP_PROJECT_ID", "enterprise-lakehouse-prod").strip(),
        gcp_region=os.getenv("GCP_REGION", "us-central1").strip(),
        gcp_gcs_bucket=os.getenv("GCP_GCS_BUCKET", "enterprise-lakehouse-gcp-raw").strip(),
    )

    return MultiCloudConfig(
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        table_format_mode=os.getenv("TABLE_FORMAT_MODE", "both").strip().lower(),
        sources_dir=_resolve_path("SOURCES_DIR", "data/sources", root),
        lakehouse_root_dir=_resolve_path("LAKEHOUSE_ROOT_DIR", "data/lakehouse", root),
        catalog_db_path=_resolve_path("CATALOG_DB_PATH", "data/catalog/federated_catalog.db", root),
        quarantine_dir=_resolve_path("QUARANTINE_DIR", "data/quarantine", root),
        project_root=root,
        cloud=cloud,
        catalog_name=os.getenv("CATALOG_NAME", "enterprise_multicloud_catalog").strip(),
        default_role=os.getenv("DEFAULT_ROLE", "data_engineer").strip().lower(),
        max_input_file_mb=max_mb,
    )
