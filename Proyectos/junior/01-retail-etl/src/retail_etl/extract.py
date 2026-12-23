"""Módulo de extracción: lectura y validación de esquema de archivos CSV."""

from __future__ import annotations

import csv
import re
from pathlib import Path
from typing import Iterable

import pandas as pd

from retail_etl.logger import get_logger

logger = get_logger(__name__)

REQUIRED_COLUMNS: tuple[str, ...] = (
    "transaction_id",
    "sale_date",
    "store_id",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "payment_method",
)


class ExtractionError(Exception):
    """Error lanzado cuando falla la lectura o validación estructural del CSV."""


def normalize_column_name(column: str) -> str:
    """Convierte nombres de columna a snake_case en minúsculas sin caracteres extra."""
    cleaned = column.strip().lower()
    cleaned = re.sub(r"[^a-z0-9]+", "_", cleaned)
    return cleaned.strip("_")


def discover_csv_files(source: Path | Iterable[Path]) -> list[Path]:
    """Resuelve un archivo CSV, un directorio o una lista de rutas a archivos CSV ordenados."""
    if isinstance(source, Path):
        if not source.exists():
            raise ExtractionError(f"La ruta de entrada no existe: {source}")
        if source.is_file():
            if source.suffix.lower() != ".csv":
                raise ExtractionError(f"El archivo de entrada no es un CSV: {source}")
            return [source]
        files = sorted(source.glob("*.csv"))
        if not files:
            raise ExtractionError(f"No se encontraron archivos CSV en: {source}")
        return files

    files = [Path(p) for p in source]
    if not files:
        raise ExtractionError("No se proporcionaron archivos CSV para extraer.")
    missing = [str(p) for p in files if not p.exists()]
    if missing:
        raise ExtractionError(f"Archivos CSV inexistentes: {', '.join(missing)}")
    return sorted(files)


def extract_csv_files(
    source: Path | Iterable[Path],
    max_file_size_mb: int = 100,
) -> tuple[pd.DataFrame, list[Path]]:
    """Lee uno o varios archivos CSV, normaliza encabezados y valida columnas obligatorias.

    Todos los campos se leen inicialmente como string para delegar la validación
    estricta de tipos y la cuarentena al módulo de transformación.
    """
    files = discover_csv_files(source)
    max_bytes = max_file_size_mb * 1024 * 1024
    frames: list[pd.DataFrame] = []

    for csv_path in files:
        file_size = csv_path.stat().st_size
        if file_size > max_bytes:
            raise ExtractionError(
                f"El archivo '{csv_path.name}' excede el límite permitido de {max_file_size_mb} MB."
            )
        logger.info("Extrayendo archivo CSV: %s", csv_path.name)
        try:
            with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
                reader = csv.reader(fh)
                raw_header = next(reader, None)
                if not raw_header:
                    raise ExtractionError(f"El archivo '{csv_path.name}' está vacío o sin encabezados.")
                expected_cols = len(raw_header)
                for line_no, row in enumerate(reader, start=2):
                    if not row or not any(cell.strip() for cell in row):
                        continue
                    if len(row) > expected_cols:
                        raise ExtractionError(
                            f"El archivo '{csv_path.name}' contiene columnas sobrantes en la fila "
                            f"{line_no} (esperadas={expected_cols}, encontradas={len(row)})."
                        )
        except ExtractionError:
            raise
        except Exception as exc:
            raise ExtractionError(f"Error leyendo encabezados de '{csv_path}': {exc}") from exc
        raw_norm = [normalize_column_name(col) for col in raw_header]
        seen_raw: set[str] = set()
        raw_dups = sorted({c for c in raw_norm if c in seen_raw or seen_raw.add(c)})
        if raw_dups:
            raise ExtractionError(
                f"El archivo '{csv_path.name}' contiene columnas duplicadas tras normalizar: {raw_dups}"
            )
        try:
            df = pd.read_csv(
                csv_path,
                dtype=str,
                encoding="utf-8-sig",
                keep_default_na=True,
                index_col=False,
                on_bad_lines="error",
            )
        except Exception as exc:
            raise ExtractionError(f"Error leyendo '{csv_path}': {exc}") from exc

        df.columns = raw_norm

        missing_cols = [col for col in REQUIRED_COLUMNS if col not in df.columns]
        if missing_cols:
            raise ExtractionError(
                f"El archivo '{csv_path.name}' no contiene columnas obligatorias: {missing_cols}"
            )

        df = df[list(REQUIRED_COLUMNS)].copy()
        df["source_file"] = csv_path.name
        frames.append(df)
        logger.info("Filas leídas de %s: %d", csv_path.name, len(df))

    combined = pd.concat(frames, ignore_index=True)
    logger.info(
        "Extracción completada: %d archivo(s), %d filas totales.",
        len(files),
        len(combined),
    )
    return combined, files
