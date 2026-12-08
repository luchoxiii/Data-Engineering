"""Capa de abstracción de almacenamiento multi-cloud (AWS S3, Azure ADLS Gen2, GCP GCS)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from .config import MultiCloudConfig
from .security import check_file_size, safe_subpath, sha256_file

CLOUD_ZONES: tuple[str, ...] = ("aws_s3", "azure_adls", "gcp_gcs")


@dataclass(frozen=True)
class CloudSourceObject:
    cloud_zone: str
    logical_uri: str
    local_path: Path
    file_format: str
    size_bytes: int
    sha256_hex: str


def build_cloud_uri(config: MultiCloudConfig, cloud_zone: str, filename: str) -> str:
    """Construye la URI canónica de cada nube sin exponer credenciales."""
    if cloud_zone == "aws_s3":
        return f"s3://{config.cloud.aws_s3_bucket}/raw/{filename}"
    if cloud_zone == "azure_adls":
        return (
            f"abfss://{config.cloud.azure_container}@"
            f"{config.cloud.azure_storage_account}.dfs.core.windows.net/raw/{filename}"
        )
    if cloud_zone == "gcp_gcs":
        return f"gs://{config.cloud.gcp_gcs_bucket}/raw/{filename}"
    raise ValueError(f"Zona cloud no soportada: '{cloud_zone}'")


def verify_cloud_execution_ready(config: MultiCloudConfig) -> None:
    """Falla rápido en EXECUTION_MODE='cloud' si faltan SDKs o identidad federada (sin fallback silencioso)."""
    if config.execution_mode == "local":
        return

    missing_sdks: list[str] = []
    for mod, extra in (
        ("boto3", "aws"),
        ("azure.storage.filedatalake", "azure"),
        ("google.cloud.storage", "gcp"),
    ):
        try:
            __import__(mod)
        except ImportError:
            missing_sdks.append(f"{mod} (pip install -e .[{extra}])")

    if missing_sdks:
        raise RuntimeError(
            "EXECUTION_MODE='cloud' requiere los SDKs multi-cloud instalados y autenticación federada "
            f"(OIDC / Managed Identity / ADC). Faltantes: {', '.join(missing_sdks)}. "
            "No se permite fallback silencioso a almacenamiento local."
        )
    raise RuntimeError(
        "SDKs multi-cloud detectados: ejecutá `scripts/deploy_multicloud.ps1 -Action plan` "
        "y credenciales federadas activas para operar sobre buckets reales."
    )


def discover_multicloud_sources(config: MultiCloudConfig) -> list[CloudSourceObject]:
    """Descubre objetos fuente en las 3 zonas cloud (AWS S3, Azure ADLS Gen2 y GCP GCS)."""
    verify_cloud_execution_ready(config)
    discovered: list[CloudSourceObject] = []

    for zone in CLOUD_ZONES:
        zone_dir = safe_subpath(config.sources_dir, zone)
        if not zone_dir.exists() or not zone_dir.is_dir():
            continue
        for file_path in sorted(zone_dir.iterdir()):
            if not file_path.is_file():
                continue
            ext = file_path.suffix.lower()
            if ext not in {".csv", ".jsonl", ".json"}:
                continue
            safe_file = safe_subpath(zone_dir, file_path.name)
            size_bytes = check_file_size(safe_file, config.max_input_file_mb)
            discovered.append(
                CloudSourceObject(
                    cloud_zone=zone,
                    logical_uri=build_cloud_uri(config, zone, safe_file.name),
                    local_path=safe_file,
                    file_format="jsonl" if ext in {".jsonl", ".json"} else "csv",
                    size_bytes=size_bytes,
                    sha256_hex=sha256_file(safe_file),
                )
            )
    if not discovered:
        raise FileNotFoundError(f"No se encontraron fuentes multi-cloud en: {config.sources_dir}")
    return discovered
