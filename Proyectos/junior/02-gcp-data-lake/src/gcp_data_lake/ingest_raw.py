"""Módulo de ingesta: carga archivos CSV y JSON originales hacia la zona `raw/`."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from gcp_data_lake.logger import get_logger
from gcp_data_lake.storage import StorageBackend

logger = get_logger(__name__)

SUPPORTED_EXTENSIONS: frozenset[str] = frozenset({".csv", ".json"})


class IngestError(Exception):
    """Error lanzado cuando no hay archivos válidos para ingerir en la zona raw."""


def discover_source_files(source_path: Path) -> list[Path]:
    """Encuentra archivos CSV y JSON en un archivo individual o directorio."""
    if not source_path.exists():
        raise IngestError(f"La ruta de origen no existe: {source_path}")

    if source_path.is_file():
        if source_path.suffix.lower() not in SUPPORTED_EXTENSIONS:
            raise IngestError(f"Formato no soportado: {source_path.suffix}")
        return [source_path]

    files = sorted(
        p for p in source_path.iterdir()
        if p.is_file() and p.suffix.lower() in SUPPORTED_EXTENSIONS
    )
    if not files:
        raise IngestError(f"No se encontraron archivos CSV o JSON en: {source_path}")
    return files


def ingest_to_raw(
    source_path: Path,
    storage: StorageBackend,
    raw_prefix: str = "raw",
    ingestion_date: date | None = None,
    max_file_size_mb: int = 100,
) -> list[str]:
    """Sube archivos CSV/JSON sin modificar a `raw/orders/ingestion_date=YYYY-MM-DD/`."""
    files = discover_source_files(source_path)
    dt = ingestion_date or date.today()
    max_bytes = max_file_size_mb * 1024 * 1024
    uploaded_keys: list[str] = []

    for local_file in files:
        if local_file.stat().st_size > max_bytes:
            raise IngestError(
                f"El archivo '{local_file.name}' excede el límite permitido de {max_file_size_mb} MB."
            )
        key = f"{raw_prefix.strip('/')}/orders/ingestion_date={dt.isoformat()}/{local_file.name}"
        uri = storage.upload_file(key, local_file)
        uploaded_keys.append(key)
        logger.info("Ingestado en zona raw: %s -> %s", local_file.name, uri)

    logger.info("Ingesta raw completada: %d archivo(s).", len(uploaded_keys))
    return uploaded_keys
