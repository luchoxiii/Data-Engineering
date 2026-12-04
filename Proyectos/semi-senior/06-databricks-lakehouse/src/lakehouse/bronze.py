"""Capa Bronze: ingesta cruda e inmutable hacia Delta Lake con metadatos de linaje."""

from __future__ import annotations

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

BRONZE_ARROW_SCHEMA = pa.schema(
    [
        *[pa.field(col, pa.string(), nullable=True) for col in REQUIRED_LANDING_COLUMNS],
        pa.field("_source_file", pa.string(), nullable=False),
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


def ingest_bronze_batch(
    config: LakehouseConfig,
    batch_files: list[Path],
    batch_id: str,
) -> BronzeResult:
    """Ingesta archivos CSV crudos en la tabla Delta `bronze/orders_raw` (append inmutable)."""
    if not batch_files:
        raise FileNotFoundError("No se proporcionaron archivos CSV para la ingesta Bronze.")

    ingested_at = datetime.now(timezone.utc).isoformat()
    frames: list[pd.DataFrame] = []

    for csv_path in sorted(batch_files):
        df = read_checked_csv(csv_path, max_file_size_mb=config.max_input_file_mb)
        missing = [c for c in REQUIRED_LANDING_COLUMNS if c not in df.columns]
        if missing:
            raise ValueError(f"Columnas faltantes en '{csv_path.name}': {missing}")

        subset = df[list(REQUIRED_LANDING_COLUMNS)].copy()
        subset["_source_file"] = csv_path.name
        subset["_batch_id"] = batch_id
        subset["_ingested_at"] = ingested_at
        frames.append(subset)

    combined = pd.concat(frames, ignore_index=True)
    arrow_table = pa.Table.from_pandas(combined, schema=BRONZE_ARROW_SCHEMA, preserve_index=False)

    bronze_path = safe_table_path(
        config.lakehouse_root_dir,
        config.unity_catalog.bronze_schema,
        "orders_raw",
    )
    bronze_path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(bronze_path), arrow_table, mode="append")

    version = DeltaTable(str(bronze_path)).version()
    logger.info(
        "Bronze Delta append completado | archivos=%d | filas=%d | delta_version=%d",
        len(batch_files),
        len(combined),
        version,
    )
    return BronzeResult(
        table_path=bronze_path,
        files_ingested=len(batch_files),
        rows_appended=len(combined),
        delta_version=version,
    )
