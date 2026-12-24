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


def _safe_staged_path(zone_stage: Path, raw_key: str) -> Path:
    """Preserva la subruta relativa bajo `raw/` evitando colisiones entre particiones y Path Traversal (CWE-22)."""
    clean_key = raw_key.lstrip("/")
    rel = clean_key[4:] if clean_key.startswith("raw/") else clean_key
    parts = [p for p in rel.split("/") if p and p != "."]
    if not parts:
        raise ValueError(f"Clave de objeto cloud vacía o inválida: '{raw_key}'")
    dst = safe_subpath(zone_stage, *parts)
    dst.parent.mkdir(parents=True, exist_ok=True)
    return dst


def _download_aws_sources(config: MultiCloudConfig, stage_root: Path) -> list[CloudSourceObject]:
    import boto3

    s3 = boto3.client("s3", region_name=config.cloud.aws_region)
    zone_stage = safe_subpath(stage_root, "aws_s3")
    zone_stage.mkdir(parents=True, exist_ok=True)
    found: list[CloudSourceObject] = []

    token: str | None = None
    while True:
        req_kwargs: dict[str, Any] = {"Bucket": config.cloud.aws_s3_bucket, "Prefix": "raw/"}
        if token:
            req_kwargs["ContinuationToken"] = token
        resp: dict[str, Any] = s3.list_objects_v2(**req_kwargs)
        for item in resp.get("Contents", []) or []:
            key = str(item.get("Key", ""))
            filename = Path(key).name
            ext = Path(filename).suffix.lower()
            if not filename or ext not in ALLOWED_EXTS:
                continue
            size_hint = int(item.get("Size", 0))
            if size_hint > config.max_input_file_mb * 1024 * 1024:
                raise ValueError(f"Objeto S3 '{key}' excede MAX_INPUT_FILE_MB ({config.max_input_file_mb} MB).")
            dst = _safe_staged_path(zone_stage, key)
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
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
        if not token:
            break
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
        dst = _safe_staged_path(zone_stage, rel_name)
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
        dst = _safe_staged_path(zone_stage, blob_name)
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
    *,
    catalog: object | None = None,
    table_fqn: str | None = None,
    version: int | None = None,
) -> dict[str, int]:
    """Sincroniza artefactos Parquet/Delta/Iceberg hacia S3, ADLS Gen2 y GCS con estado persistido y reintento por proveedor."""
    if config.execution_mode != "cloud":
        return {}
    verify_cloud_execution_ready(config)

    providers = ("aws_s3", "azure_adls", "gcp_gcs")
    if catalog is not None and table_fqn is not None and version is not None:
        pending = list(getattr(catalog, "pending_cloud_providers")(table_fqn, version, providers))
    else:
        pending = list(providers)

    if not pending:
        return {}

    files = sorted(
        p for p in layer_dir.rglob("*") if p.is_file() and not p.name.endswith((".lock", ".flock"))
    )
    if not files:
        return {p: 0 for p in pending}

    counts: dict[str, int] = {}
    errors: list[str] = []

    def _mark(provider: str, status: str, n: int = 0, err: str = "") -> None:
        if catalog is not None and table_fqn is not None and version is not None:
            getattr(catalog, "record_cloud_publish")(table_fqn, version, provider, status, n, err)

    if "aws_s3" in pending:
        try:
            import boto3

            s3 = boto3.client("s3", region_name=config.cloud.aws_region)
            n_aws = 0
            for local_file in files:
                rel = local_file.relative_to(layer_dir).as_posix()
                remote_key = f"{layer_prefix.strip('/')}/{rel}"
                s3.upload_file(str(local_file), config.cloud.aws_s3_bucket, remote_key)
                n_aws += 1
            counts["aws_s3"] = n_aws
            _mark("aws_s3", "PUBLISHED", n_aws)
        except Exception as exc:  # noqa: BLE001
            _mark("aws_s3", "FAILED", 0, f"{type(exc).__name__}: {exc}")
            errors.append(f"aws_s3: {exc}")

    if "azure_adls" in pending:
        try:
            from azure.identity import DefaultAzureCredential
            from azure.storage.filedatalake import DataLakeServiceClient

            adls_url = f"https://{config.cloud.azure_storage_account}.dfs.core.windows.net"
            adls_fs = DataLakeServiceClient(
                account_url=adls_url, credential=DefaultAzureCredential()
            ).get_file_system_client(config.cloud.azure_container)
            n_az = 0
            for local_file in files:
                rel = local_file.relative_to(layer_dir).as_posix()
                remote_key = f"{layer_prefix.strip('/')}/{rel}"
                adls_fs.get_file_client(remote_key).upload_data(local_file.read_bytes(), overwrite=True)
                n_az += 1
            counts["azure_adls"] = n_az
            _mark("azure_adls", "PUBLISHED", n_az)
        except Exception as exc:  # noqa: BLE001
            _mark("azure_adls", "FAILED", 0, f"{type(exc).__name__}: {exc}")
            errors.append(f"azure_adls: {exc}")

    if "gcp_gcs" in pending:
        try:
            from google.cloud import storage

            gcs_bucket = storage.Client(project=config.cloud.gcp_project_id).bucket(config.cloud.gcp_gcs_bucket)
            n_gcp = 0
            for local_file in files:
                rel = local_file.relative_to(layer_dir).as_posix()
                remote_key = f"{layer_prefix.strip('/')}/{rel}"
                gcs_bucket.blob(remote_key).upload_from_filename(str(local_file))
                n_gcp += 1
            counts["gcp_gcs"] = n_gcp
            _mark("gcp_gcs", "PUBLISHED", n_gcp)
        except Exception as exc:  # noqa: BLE001
            _mark("gcp_gcs", "FAILED", 0, f"{type(exc).__name__}: {exc}")
            errors.append(f"gcp_gcs: {exc}")

    if errors:
        raise RuntimeError(f"Publicación cloud incompleta para '{layer_prefix}': {'; '.join(errors)}")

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
