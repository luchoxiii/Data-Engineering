"""Capa Bronze: ingesta cruda e inmutable hacia Delta Lake con metadatos de linaje."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from lakehouse.config import LakehouseConfig
from lakehouse.logger import get_logger
from lakehouse.security import read_checked_csv, safe_table_path

logger = get_logger(__name__)

REQUIRED_LANDING_COLUMNS: tuple[str, ...] = (
    "order_id",
    "order_date",
    "customer_id",
    "customer_email",
    "product_id",
    "category",
    "channel",
    "region",
    "quantity",
    "unit_price",
    "discount_pct",
    "status",
)

OPTIONAL_VERSION_COLUMNS: tuple[str, ...] = (
    "event_ts",
    "updated_at",
    "source_version",
)

CANONICAL_HASH_COLUMNS: tuple[str, ...] = REQUIRED_LANDING_COLUMNS + OPTIONAL_VERSION_COLUMNS

BRONZE_ARROW_SCHEMA = pa.schema(
    [
        *[pa.field(col, pa.string(), nullable=True) for col in REQUIRED_LANDING_COLUMNS],
        *[pa.field(col, pa.string(), nullable=True) for col in OPTIONAL_VERSION_COLUMNS],
        pa.field("_source_file", pa.string(), nullable=False),
        pa.field("_source_file_sha256", pa.string(), nullable=False),
        pa.field("_record_sha256", pa.string(), nullable=False),
        pa.field("_batch_id", pa.string(), nullable=False),
        pa.field("_ingested_at", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class BronzeResult:
    table_path: Path
    files_ingested: int
    rows_appended: int
    delta_version: int
    rows_skipped_duplicate: int = 0


def compute_record_sha256(row_values: tuple[object, ...]) -> str:
    """Calcula un hash SHA-256 determinista del contenido de negocio canónico de una fila."""
    parts = ["" if pd.isna(v) else str(v).strip() for v in row_values]
    return hashlib.sha256("\x1f".join(parts).encode("utf-8")).hexdigest()


def _load_existing_bronze_identities(
    bronze_path: Path,
) -> tuple[set[tuple[str, str]], set[tuple[str, str]], int]:
    """Recupera identidades `(source_file, record_sha256)` y `(file_sha256, record_sha256)` ya ingestadas."""
    if not (bronze_path / "_delta_log").exists():
        return set(), set(), -1

    dt = DeltaTable(str(bronze_path))
    version = dt.version()
    existing_df = dt.to_pandas(engine="datafusion")
    if existing_df.empty:
        return set(), set(), version

    if "_record_sha256" not in existing_df.columns:
        for opt_col in OPTIONAL_VERSION_COLUMNS:
            if opt_col not in existing_df.columns:
                existing_df[opt_col] = None
        existing_df["_record_sha256"] = [
            compute_record_sha256(vals)
            for vals in existing_df[list(CANONICAL_HASH_COLUMNS)].itertuples(index=False, name=None)
        ]

    by_source_file: set[tuple[str, str]] = set(
        zip(
            existing_df["_source_file"].astype(str),
            existing_df["_record_sha256"].astype(str),
        )
    )
    by_file_sha: set[tuple[str, str]] = set()
    if "_source_file_sha256" in existing_df.columns:
        by_file_sha = set(
            zip(
                existing_df["_source_file_sha256"].astype(str),
                existing_df["_record_sha256"].astype(str),
            )
        )
    return by_source_file, by_file_sha, version


def ingest_bronze_batch(
    config: LakehouseConfig,
    batch_files: list[Path],
    batch_id: str,
) -> BronzeResult:
    """Ingesta archivos CSV crudos en Delta `bronze/orders_raw` con idempotencia por identidad de lote y contenido."""
    if not batch_files:
        raise FileNotFoundError("No se proporcionaron archivos CSV para la ingesta Bronze.")

    bronze_path = safe_table_path(
        config.lakehouse_root_dir,
        config.unity_catalog.bronze_schema,
        "orders_raw",
    )
    existing_by_file, existing_by_file_sha, existing_version = _load_existing_bronze_identities(bronze_path)

    ingested_at = datetime.now(timezone.utc).isoformat()
    frames: list[pd.DataFrame] = []
    rows_skipped_duplicate = 0

    for csv_path in sorted(batch_files):
        df = read_checked_csv(csv_path, max_file_size_mb=config.max_input_file_mb)
        missing = [c for c in REQUIRED_LANDING_COLUMNS if c not in df.columns]
        if missing:
            raise ValueError(f"Columnas faltantes en '{csv_path.name}': {missing}")

        file_sha256 = hashlib.sha256(csv_path.read_bytes()).hexdigest()
        subset = df[list(REQUIRED_LANDING_COLUMNS)].copy()
        for opt_col in OPTIONAL_VERSION_COLUMNS:
            if opt_col in df.columns:
                subset[opt_col] = df[opt_col]
            else:
                subset[opt_col] = pd.Series([None] * len(subset), index=subset.index, dtype="object")

        record_hashes = [
            compute_record_sha256(vals)
            for vals in subset[list(CANONICAL_HASH_COLUMNS)].itertuples(index=False, name=None)
        ]
        subset["_source_file"] = csv_path.name
        subset["_source_file_sha256"] = file_sha256
        subset["_record_sha256"] = record_hashes
        subset["_batch_id"] = batch_id
        subset["_ingested_at"] = ingested_at

        keep_mask = [
            (csv_path.name, rec_sha) not in existing_by_file
            and (file_sha256, rec_sha) not in existing_by_file_sha
            for rec_sha in record_hashes
        ]
        skipped_here = sum(1 for keep in keep_mask if not keep)
        rows_skipped_duplicate += skipped_here

        # Registrar las identidades del archivo procesado para evitar duplicar un archivo repetido en batch_files
        for rec_sha in record_hashes:
            existing_by_file.add((csv_path.name, rec_sha))
            existing_by_file_sha.add((file_sha256, rec_sha))

        filtered = subset.loc[keep_mask].copy()
        if not filtered.empty:
            frames.append(filtered)

    if not frames:
        logger.info(
            "Bronze Delta append omitido (lote idéntico ya ingestado) | archivos=%d | duplicados_omitidos=%d | delta_version=%d",
            len(batch_files),
            rows_skipped_duplicate,
            existing_version,
        )
        return BronzeResult(
            table_path=bronze_path,
            files_ingested=len(batch_files),
            rows_appended=0,
            delta_version=existing_version,
            rows_skipped_duplicate=rows_skipped_duplicate,
        )

    combined = pd.concat(frames, ignore_index=True)
    arrow_table = pa.Table.from_pandas(combined, schema=BRONZE_ARROW_SCHEMA, preserve_index=False)

    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(bronze_path), arrow_table, mode="append")

    version = DeltaTable(str(bronze_path)).version()
    logger.info(
        "Bronze Delta append completado | archivos=%d | filas=%d | duplicados_omitidos=%d | delta_version=%d",
        len(batch_files),
        len(combined),
        rows_skipped_duplicate,
        version,
    )
    return BronzeResult(
        table_path=bronze_path,
        files_ingested=len(batch_files),
        rows_appended=len(combined),
        delta_version=version,
        rows_skipped_duplicate=rows_skipped_duplicate,
    )
