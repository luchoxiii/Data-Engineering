"""Emulación local endurecida de ADLS Gen2 con protección anti-Path Traversal (OWASP A01)."""

from __future__ import annotations

from datetime import date
from pathlib import Path, PurePosixPath

from adf_integration.logger import get_logger

logger = get_logger(__name__)


def validate_adls_path(relative_path: str) -> str:
    """Valida que una ruta relativa en ADLS no contenga Path Traversal (CWE-22)."""
    if not relative_path or "\x00" in relative_path or "\\" in relative_path:
        raise ValueError(f"Ruta ADLS inválida o insegura: '{relative_path}'")

    normalized = relative_path.lstrip("/")
    if not normalized:
        raise ValueError("La ruta ADLS no puede estar vacía.")

    parts = PurePosixPath(normalized).parts
    if any(part in ("..", ".", "") or ":" in part for part in parts):
        raise ValueError(f"Path traversal detectado en ruta ADLS: '{relative_path}'")

    return "/".join(parts)


class LocalADLSBackend:
    """Replica el contenedor ADLS Gen2 (`raw/sales/processing_date=YYYY-MM-DD/...`) en disco."""

    def __init__(self, root_dir: Path, container: str = "datalake") -> None:
        safe_container = validate_adls_path(container)
        if "/" in safe_container:
            raise ValueError(f"Nombre de contenedor ADLS inválido (no puede incluir '/'): '{container}'")
        base = root_dir.resolve()
        self.root_dir = (base / safe_container).resolve()
        if not self.root_dir.is_relative_to(base):
            raise ValueError(f"Contenedor ADLS fuera del directorio raíz: '{container}'")
        self.root_dir.mkdir(parents=True, exist_ok=True)

    def _to_path(self, relative_path: str) -> Path:
        safe_rel = validate_adls_path(relative_path)
        candidate = (self.root_dir / Path(*safe_rel.split("/"))).resolve()
        if not candidate.is_relative_to(self.root_dir) or candidate == self.root_dir:
            raise ValueError(f"Ruta fuera del contenedor ADLS: '{relative_path}'")
        return candidate

    def copy_to_raw(
        self,
        source_file: Path,
        processing_date: date,
        max_file_size_mb: int = 100,
    ) -> tuple[str, Path]:
        """Simula la actividad CopySourceToAdlsRaw validando tamaño y ruta destino."""
        if not source_file.exists() or not source_file.is_file():
            raise FileNotFoundError(f"Archivo de origen no encontrado: {source_file}")

        size_bytes = source_file.stat().st_size
        if size_bytes == 0:
            raise ValueError(f"El archivo de origen está vacío: {source_file.name}")
        if size_bytes > max_file_size_mb * 1024 * 1024:
            raise ValueError(
                f"El archivo '{source_file.name}' excede el límite permitido de {max_file_size_mb} MB."
            )

        safe_name = validate_adls_path(source_file.name)
        rel_path = f"raw/sales/processing_date={processing_date.isoformat()}/{safe_name}"
        dest = self._to_path(rel_path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(source_file.read_bytes())

        logger.info("Archivo copiado a ADLS Gen2 (raw): %s (%d bytes)", rel_path, size_bytes)
        return rel_path, dest
