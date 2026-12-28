"""Capa Parquet de producción acelerada con Rust (Polars/Arrow) + fallback PyArrow/Pandas."""

from __future__ import annotations

import shutil
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    import polars as _pl
except ImportError:  # pragma: no cover - fallback a PyArrow/Pandas
    _pl = None

from .logger import get_logger
from .security import safe_subpath, validate_run_id

logger = get_logger(__name__)

VALID_PARQUET_CODECS: frozenset[str] = frozenset({"snappy", "zstd", "gzip"})


@dataclass(frozen=True)
class ParquetDatasetSummary:
    dataset_path: str
    codec: str
    partitions_written: int
    files_count: int
    total_bytes: int
    total_rows: int
    row_groups_total: int
    schema_columns: tuple[str, ...]
    verified_readback_ok: bool


def validate_parquet_codec(codec: str) -> str:
    norm = codec.strip().lower()
    if norm not in VALID_PARQUET_CODECS:
        raise ValueError(
            f"PARQUET_CODEC inválido: '{codec}'. Permitidos: {sorted(VALID_PARQUET_CODECS)}"
        )
    return norm


def write_hive_partitioned_parquet(
    df: Any,
    output_root: Path,
    schema: pa.Schema,
    *,
    codec: str = "snappy",
    row_group_size: int = 65_536,
    dataset_name: str = "orders_analytics",
) -> ParquetDatasetSummary:
    """Escribe Parquet particionado estilo Hive (`order_year/order_month`) en staging y promueve atómicamente."""
    safe_codec = validate_parquet_codec(codec)
    output_root.mkdir(parents=True, exist_ok=True)
    dataset_dir = safe_subpath(output_root, dataset_name)

    cols = [field.name for field in schema]
    is_polars = _pl is not None and isinstance(df, _pl.DataFrame)
    row_count = df.height if is_polars else len(df)

    # Escritura en dos fases: escribir y verificar 100% en directorio staging temporal;
    # solo tras validar el nuevo dataset se reemplaza `dataset_dir` (si falla, el anterior queda intacto).
    staging_name = f"{dataset_name}_staging_{uuid.uuid4().hex[:10]}"
    backup_name = f"{dataset_name}_backup_{uuid.uuid4().hex[:10]}"
    staging_dir = safe_subpath(output_root, staging_name)
    backup_dir = safe_subpath(output_root, backup_name)
    staging_dir.mkdir(parents=True, exist_ok=False)

    partitions_written = 0
    total_bytes = 0
    row_groups_total = 0

    try:
        if row_count > 0:
            if _pl is not None:
                pl_df = df if is_polars else _pl.from_pandas(df[cols])
                pl_df = pl_df.select(cols).with_columns(
                    _pl.col("order_date").cast(_pl.String).str.slice(0, 4).alias("_py_year"),
                    _pl.col("order_date").cast(_pl.String).str.slice(5, 2).alias("_py_month"),
                )
                parts = pl_df.partition_by(["_py_year", "_py_month"], as_dict=True, include_key=False)
                for (year_val, month_val), part_df in sorted(parts.items()):
                    part_dir = safe_subpath(
                        output_root,
                        staging_name,
                        f"order_year={year_val}",
                        f"order_month={month_val}",
                        allow_hive=True,
                    )
                    part_dir.mkdir(parents=True, exist_ok=True)
                    out_file = part_dir / "part-00000.parquet"
                    # Escritura columnar nativa en Rust (Polars Parquet writer, cero conversión a Pandas)
                    part_df.select(cols).write_parquet(
                        out_file,
                        compression=safe_codec,
                        statistics=True,
                        row_group_size=row_group_size,
                    )
                    meta = pq.read_metadata(out_file)
                    partitions_written += 1
                    total_bytes += out_file.stat().st_size
                    row_groups_total += meta.num_row_groups
            else:
                work = df.copy()
                work["order_year"] = work["order_date"].astype(str).str.slice(0, 4)
                work["order_month"] = work["order_date"].astype(str).str.slice(5, 7)

                for (year_val, month_val), grp in work.groupby(["order_year", "order_month"], sort=True):
                    part_dir = safe_subpath(
                        output_root,
                        staging_name,
                        f"order_year={year_val}",
                        f"order_month={month_val}",
                        allow_hive=True,
                    )
                    part_dir.mkdir(parents=True, exist_ok=True)
                    out_file = part_dir / "part-00000.parquet"
                    table = pa.Table.from_pandas(grp[cols], schema=schema, preserve_index=False)
                    pq.write_table(
                        table,
                        out_file,
                        compression=safe_codec,
                        use_dictionary=True,
                        write_statistics=True,
                        row_group_size=row_group_size,
                    )
                    meta = pq.read_metadata(out_file)
                    partitions_written += 1
                    total_bytes += out_file.stat().st_size
                    row_groups_total += meta.num_row_groups

        verified_ok, readback_rows = verify_parquet_dataset(
            staging_dir,
            expected_rows=row_count,
            expected_columns=tuple(cols),
        )
        if not verified_ok:
            raise RuntimeError(
                f"Verificación de staging Parquet fallida para '{dataset_name}'; se preserva el dataset anterior."
            )

        # Promoción segura con rollback si falla el reemplazo final
        had_previous = dataset_dir.exists()
        if had_previous:
            dataset_dir.rename(backup_dir)
        try:
            staging_dir.rename(dataset_dir)
        except Exception:
            if had_previous and backup_dir.exists() and not dataset_dir.exists():
                backup_dir.rename(dataset_dir)
            raise
        if had_previous and backup_dir.exists():
            shutil.rmtree(backup_dir)
    finally:
        if staging_dir.exists():
            shutil.rmtree(staging_dir, ignore_errors=True)
    logger.info(
        "Parquet Hive escrito y verificado | codec=%s | particiones=%d | filas=%d | bytes=%d | ok=%s",
        safe_codec,
        partitions_written,
        readback_rows,
        total_bytes,
        verified_ok,
    )
    return ParquetDatasetSummary(
        dataset_path=str(dataset_dir),
        codec=safe_codec,
        partitions_written=partitions_written,
        files_count=partitions_written,
        total_bytes=total_bytes,
        total_rows=readback_rows,
        row_groups_total=row_groups_total,
        schema_columns=tuple(cols),
        verified_readback_ok=verified_ok,
    )


def write_quarantine_parquet(
    df: pd.DataFrame,
    quarantine_dir: Path,
    run_id: str,
    *,
    codec: str = "snappy",
) -> Path:
    """Persiste registros de cuarentena en formato Parquet columnar (además de CSV sanitizado)."""
    safe_id = validate_run_id(run_id)
    safe_codec = validate_parquet_codec(codec)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = (quarantine_dir / f"spark_quarantine_{safe_id}.parquet").resolve()
    if not out_path.is_relative_to(quarantine_dir.resolve()):
        raise ValueError("Path Traversal detectado en ruta Parquet de cuarentena.")

    dedup_df = df.drop_duplicates().astype(str).reset_index(drop=True)
    if _pl is not None:
        _pl.from_pandas(dedup_df).write_parquet(out_path, compression=safe_codec, statistics=True)
    else:
        table = pa.Table.from_pandas(dedup_df, preserve_index=False)
        pq.write_table(table, out_path, compression=safe_codec, use_dictionary=True, write_statistics=True)
    return out_path


def verify_parquet_dataset(
    dataset_dir: Path,
    *,
    expected_rows: int | None = None,
    expected_columns: tuple[str, ...] | None = None,
) -> tuple[bool, int]:
    """Lee de vuelta el dataset Parquet Hive particionado y valida filas, esquema e integridad."""
    parquet_files = sorted(dataset_dir.rglob("*.parquet"))
    if not parquet_files:
        return (expected_rows in (None, 0)), 0

    total_rows = 0
    for pf in parquet_files:
        meta = pq.read_metadata(pf)
        total_rows += meta.num_rows
        if expected_columns is not None:
            file_cols = tuple(pq.read_schema(pf).names)
            if file_cols != expected_columns:
                logger.error("Esquema Parquet inesperado en %s: %s != %s", pf.name, file_cols, expected_columns)
                return False, total_rows

    # Lectura real vía ParquetDataset (valida partition discovery estilo Hive)
    dataset = pq.ParquetDataset(dataset_dir)
    read_rows = dataset.read(columns=[expected_columns[0]] if expected_columns else None).num_rows
    rows_ok = (read_rows == total_rows) and (expected_rows is None or read_rows == expected_rows)
    return rows_ok, int(read_rows)
