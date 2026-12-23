"""Abstracción de almacenamiento para zonas del Data Lake (Local y Google Cloud Storage)."""

from __future__ import annotations

import os
import shutil
import uuid
from pathlib import Path, PurePosixPath
from typing import Protocol

from gcp_data_lake.config import DataLakeConfig
from gcp_data_lake.logger import get_logger

logger = get_logger(__name__)


def validate_object_key(key: str) -> str:
    """Valida que una clave de objeto no contenga Path Traversal (OWASP A01 / CWE-22)."""
    if not key or "\x00" in key or "\\" in key:
        raise ValueError(f"Clave de objeto inválida o insegura: '{key}'")

    normalized = key.lstrip("/")
    if not normalized:
        raise ValueError("La clave de objeto no puede estar vacía.")

    parts = PurePosixPath(normalized).parts
    if any(part in ("..", ".", "") or ":" in part for part in parts):
        raise ValueError(f"Path traversal detectado en clave de objeto: '{key}'")

    return "/".join(parts)


class StorageBackend(Protocol):
    """Interfaz común para operar sobre zonas `raw/` y `processed/`."""

    def upload_bytes(self, key: str, data: bytes, content_type: str | None = None) -> str:
        ...

    def upload_file(self, key: str, local_path: Path) -> str:
        ...

    def download_bytes(self, key: str) -> bytes:
        ...

    def list_keys(self, prefix: str) -> list[str]:
        ...

    def delete_key(self, key: str) -> bool:
        ...

    def delete_prefix(self, prefix: str) -> int:
        ...


class LocalStorageBackend:
    """Backend en disco local que replica la estructura de claves de un bucket GCS."""

    def __init__(self, root_dir: Path) -> None:
        self.root_dir = root_dir.resolve()
        self.root_dir.mkdir(parents=True, exist_ok=True)

    def _to_path(self, key: str) -> Path:
        safe_key = validate_object_key(key)
        candidate = (self.root_dir / Path(*safe_key.split("/"))).resolve()
        if not candidate.is_relative_to(self.root_dir) or candidate == self.root_dir:
            raise ValueError(f"Ruta fuera del directorio del Data Lake: '{key}'")
        return candidate

    def upload_bytes(self, key: str, data: bytes, content_type: str | None = None) -> str:
        dest = self._to_path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp_dest = dest.parent / f".{dest.name}.{uuid.uuid4().hex[:8]}.tmp"
        try:
            tmp_dest.write_bytes(data)
            os.replace(tmp_dest, dest)
        except Exception:
            if tmp_dest.exists():
                tmp_dest.unlink(missing_ok=True)
            raise
        return str(dest)

    def upload_file(self, key: str, local_path: Path) -> str:
        return self.upload_bytes(key, local_path.read_bytes())

    def download_bytes(self, key: str) -> bytes:
        src = self._to_path(key)
        if not src.exists():
            raise FileNotFoundError(f"Objeto no encontrado en almacenamiento local: {key}")
        return src.read_bytes()

    def list_keys(self, prefix: str) -> list[str]:
        base = self._to_path(prefix)
        if not base.exists():
            return []
        keys = [
            p.relative_to(self.root_dir).as_posix()
            for p in base.rglob("*")
            if p.is_file()
        ]
        return sorted(keys)

    def delete_key(self, key: str) -> bool:
        target = self._to_path(key)
        if not target.exists() or not target.is_file():
            return False
        target.unlink()
        parent = target.parent
        while parent != self.root_dir and parent.exists():
            try:
                parent.rmdir()
            except OSError:
                break
            parent = parent.parent
        return True

    def delete_prefix(self, prefix: str) -> int:
        target = self._to_path(prefix)
        if not target.exists():
            return 0
        count = sum(1 for p in target.rglob("*") if p.is_file())
        shutil.rmtree(target)
        return count


class GCSStorageBackend:
    """Backend real sobre Google Cloud Storage."""

    def __init__(self, project_id: str, bucket_name: str, client=None) -> None:
        if client is None:
            from google.cloud import storage

            client = storage.Client(project=project_id)
        self.client = client
        self.bucket_name = bucket_name
        self.bucket = client.bucket(bucket_name)

    def upload_bytes(self, key: str, data: bytes, content_type: str | None = None) -> str:
        safe_key = validate_object_key(key)
        blob = self.bucket.blob(safe_key)
        blob.upload_from_string(data, content_type=content_type)
        return f"gs://{self.bucket_name}/{safe_key}"

    def upload_file(self, key: str, local_path: Path) -> str:
        safe_key = validate_object_key(key)
        blob = self.bucket.blob(safe_key)
        blob.upload_from_filename(str(local_path))
        return f"gs://{self.bucket_name}/{safe_key}"

    def download_bytes(self, key: str) -> bytes:
        safe_key = validate_object_key(key)
        blob = self.bucket.blob(safe_key)
        return blob.download_as_bytes()

    def list_keys(self, prefix: str) -> list[str]:
        safe_prefix = validate_object_key(prefix).rstrip("/") + "/"
        blobs = self.client.list_blobs(self.bucket_name, prefix=safe_prefix)
        return sorted(blob.name for blob in blobs if not blob.name.endswith("/"))

    def delete_key(self, key: str) -> bool:
        safe_key = validate_object_key(key)
        blob = self.bucket.blob(safe_key)
        if hasattr(blob, "exists") and not blob.exists():
            return False
        blob.delete()
        return True

    def delete_prefix(self, prefix: str) -> int:
        safe_prefix = validate_object_key(prefix).rstrip("/") + "/"
        blobs = list(self.client.list_blobs(self.bucket_name, prefix=safe_prefix))
        for blob in blobs:
            blob.delete()
        return len(blobs)


def build_storage_backend(config: DataLakeConfig) -> StorageBackend:
    """Construye el backend de almacenamiento configurado (`local` o `gcs`)."""
    if config.storage_mode == "gcs":
        logger.info("Usando backend Google Cloud Storage: gs://%s", config.gcp.bucket_name)
        return GCSStorageBackend(
            project_id=config.gcp.project_id,
            bucket_name=config.gcp.bucket_name,
        )
    logger.info("Usando backend Local Data Lake: %s", config.local_lake_dir)
    return LocalStorageBackend(config.local_lake_dir)
