"""Capa de abstracción de almacenamiento multi-cloud (AWS S3, Azure ADLS Gen2, GCP GCS)."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import MultiCloudConfig
from .logger import get_logger
from .security import check_file_size, safe_subpath, sha256_file

logger = get_logger(__name__)

CLOUD_ZONES: tuple[str, ...] = ("aws_s3", "azure_adls", "gcp_gcs")
ALLOWED_EXTS: frozenset[str] = frozenset({".csv", ".jsonl", ".json"})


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
    """Falla rápido en EXECUTION_MODE='cloud' si faltan SDKs multi-cloud (sin fallback silencioso)."""
    if config.execution_mode == "local":
        return

    missing_sdks: list[str] = []
    for mod, extra in (
        ("boto3", "aws"),
        ("azure.storage.filedatalake", "azure"),
        ("azure.identity", "azure"),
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


def _download_aws_sources(config: MultiCloudConfig, stage_root: Path) -> list[CloudSourceObject]:
    import boto3

    s3 = boto3.client("s3", region_name=config.cloud.aws_region)
    resp: dict[str, Any] = s3.list_objects_v2(Bucket=config.cloud.aws_s3_bucket, Prefix="raw/")
    zone_stage = safe_subpath(stage_root, "aws_s3")
    zone_stage.mkdir(parents=True, exist_ok=True)
    found: list[CloudSourceObject] = []

    for item in resp.get("Contents", []) or []:
        key = str(item.get("Key", ""))
        filename = Path(key).name
        ext = Path(filename).suffix.lower()
        if not filename or ext not in ALLOWED_EXTS:
            continue
        size_hint = int(item.get("Size", 0))
        if size_hint > config.max_input_file_mb * 1024 * 1024:
            raise ValueError(f"Objeto S3 '{key}' excede MAX_INPUT_FILE_MB ({config.max_input_file_mb} MB).")
        dst = safe_subpath(zone_stage, filename)
        s3.download_file(config.cloud.aws_s3_bucket, key, str(dst))
        size_bytes = check_file_size(dst, config.max_input_file_mb)
        found.append(
            CloudSourceObject(
                cloud_zone="aws_s3",
                logical_uri=f"s3://{config.cloud.aws_s3_bucket}/{key}",
                local_path=dst,
                file_format="jsonl" if ext in {".jsonl", ".json"} else "csv",
                size_bytes=size_bytes,
                sha256_hex=sha256_file(dst),
            )
        )
    return found


def _download_azure_sources(config: MultiCloudConfig, stage_root: Path) -> list[CloudSourceObject]:
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient

    account_url = f"https://{config.cloud.azure_storage_account}.dfs.core.windows.net"
    service_client = DataLakeServiceClient(account_url=account_url, credential=DefaultAzureCredential())
    fs_client = service_client.get_file_system_client(config.cloud.azure_container)
    zone_stage = safe_subpath(stage_root, "azure_adls")
    zone_stage.mkdir(parents=True, exist_ok=True)
    found: list[CloudSourceObject] = []

    for path_item in fs_client.get_paths(path="raw"):
        if getattr(path_item, "is_directory", False):
            continue
        rel_name = str(getattr(path_item, "name", ""))
        filename = Path(rel_name).name
        ext = Path(filename).suffix.lower()
        if not filename or ext not in ALLOWED_EXTS:
            continue
        size_hint = int(getattr(path_item, "content_length", 0) or 0)
        if size_hint > config.max_input_file_mb * 1024 * 1024:
            raise ValueError(f"Objeto ADLS '{rel_name}' excede MAX_INPUT_FILE_MB ({config.max_input_file_mb} MB).")
        dst = safe_subpath(zone_stage, filename)
        file_client = fs_client.get_file_client(rel_name)
        data = file_client.download_file().readall()
        dst.write_bytes(data)
        size_bytes = check_file_size(dst, config.max_input_file_mb)
        found.append(
            CloudSourceObject(
                cloud_zone="azure_adls",
                logical_uri=(
                    f"abfss://{config.cloud.azure_container}@"
                    f"{config.cloud.azure_storage_account}.dfs.core.windows.net/{rel_name}"
                ),
                local_path=dst,
                file_format="jsonl" if ext in {".jsonl", ".json"} else "csv",
                size_bytes=size_bytes,
                sha256_hex=sha256_file(dst),
            )
        )
    return found


def _download_gcp_sources(config: MultiCloudConfig, stage_root: Path) -> list[CloudSourceObject]:
    from google.cloud import storage

    client = storage.Client(project=config.cloud.gcp_project_id)
    bucket = client.bucket(config.cloud.gcp_gcs_bucket)
    zone_stage = safe_subpath(stage_root, "gcp_gcs")
    zone_stage.mkdir(parents=True, exist_ok=True)
    found: list[CloudSourceObject] = []

    for blob in bucket.list_blobs(prefix="raw/"):
        blob_name = str(getattr(blob, "name", ""))
        filename = Path(blob_name).name
        ext = Path(filename).suffix.lower()
        if not filename or ext not in ALLOWED_EXTS:
            continue
        size_hint = int(getattr(blob, "size", 0) or 0)
        if size_hint > config.max_input_file_mb * 1024 * 1024:
            raise ValueError(f"Objeto GCS '{blob_name}' excede MAX_INPUT_FILE_MB ({config.max_input_file_mb} MB).")
        dst = safe_subpath(zone_stage, filename)
        blob.download_to_filename(str(dst))
        size_bytes = check_file_size(dst, config.max_input_file_mb)
        found.append(
            CloudSourceObject(
                cloud_zone="gcp_gcs",
                logical_uri=f"gs://{config.cloud.gcp_gcs_bucket}/{blob_name}",
                local_path=dst,
                file_format="jsonl" if ext in {".jsonl", ".json"} else "csv",
                size_bytes=size_bytes,
                sha256_hex=sha256_file(dst),
            )
        )
    return found


def publish_lakehouse_layer_to_clouds(
    config: MultiCloudConfig,
    layer_dir: Path,
    layer_prefix: str,
) -> dict[str, int]:
    """Sincroniza artefactos Parquet/Delta/Iceberg de una capa hacia S3, ADLS Gen2 y GCS en modo cloud."""
    if config.execution_mode != "cloud":
        return {}
    verify_cloud_execution_ready(config)

    import boto3
    from azure.identity import DefaultAzureCredential
    from azure.storage.filedatalake import DataLakeServiceClient
    from google.cloud import storage

    files = sorted(p for p in layer_dir.rglob("*") if p.is_file())
    if not files:
        return {"aws_s3": 0, "azure_adls": 0, "gcp_gcs": 0}

    s3 = boto3.client("s3", region_name=config.cloud.aws_region)
    adls_url = f"https://{config.cloud.azure_storage_account}.dfs.core.windows.net"
    adls_fs = DataLakeServiceClient(
        account_url=adls_url, credential=DefaultAzureCredential()
    ).get_file_system_client(config.cloud.azure_container)
    gcs_bucket = storage.Client(project=config.cloud.gcp_project_id).bucket(config.cloud.gcp_gcs_bucket)

    counts = {"aws_s3": 0, "azure_adls": 0, "gcp_gcs": 0}
    for local_file in files:
        rel = local_file.relative_to(layer_dir).as_posix()
        remote_key = f"{layer_prefix.strip('/')}/{rel}"

        s3.upload_file(str(local_file), config.cloud.aws_s3_bucket, remote_key)
        counts["aws_s3"] += 1

        adls_fs.get_file_client(remote_key).upload_data(local_file.read_bytes(), overwrite=True)
        counts["azure_adls"] += 1

        gcs_bucket.blob(remote_key).upload_from_filename(str(local_file))
        counts["gcp_gcs"] += 1

    logger.info("Sincronización cloud completada para '%s': %s", layer_prefix, counts)
    return counts


def discover_multicloud_sources(config: MultiCloudConfig) -> list[CloudSourceObject]:
    """Descubre objetos fuente en las 3 zonas cloud (local determinístico o AWS S3 + Azure ADLS + GCP GCS reales)."""
    verify_cloud_execution_ready(config)

    if config.execution_mode == "cloud":
        stage_root = safe_subpath(config.lakehouse_root_dir, "_cloud_staging")
        stage_root.mkdir(parents=True, exist_ok=True)
        discovered: list[CloudSourceObject] = []
        discovered.extend(_download_aws_sources(config, stage_root))
        discovered.extend(_download_azure_sources(config, stage_root))
        discovered.extend(_download_gcp_sources(config, stage_root))
        if not discovered:
            raise FileNotFoundError(
                "No se encontraron objetos fuente bajo 'raw/' en AWS S3, Azure ADLS Gen2 ni GCP GCS."
            )
        return discovered

    discovered = []
    for zone in CLOUD_ZONES:
        zone_dir = safe_subpath(config.sources_dir, zone)
        if not zone_dir.exists() or not zone_dir.is_dir():
            continue
        for file_path in sorted(zone_dir.iterdir()):
            if not file_path.is_file():
                continue
            ext = file_path.suffix.lower()
            if ext not in ALLOWED_EXTS:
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
