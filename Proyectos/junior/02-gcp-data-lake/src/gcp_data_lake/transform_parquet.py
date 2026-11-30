"""Transformación con PyArrow: lee CSV/JSON de `raw/`, valida y escribe Parquet particionado."""

from __future__ import annotations

import io
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from gcp_data_lake.logger import get_logger
from gcp_data_lake.storage import StorageBackend

logger = get_logger(__name__)

REQUIRED_COLUMNS: tuple[str, ...] = (
    "order_id",
    "order_date",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "channel",
    "quantity",
    "unit_price",
    "currency",
)

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.date32(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("product_name", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("quantity", pa.int64(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("total_amount", pa.float64(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("source_format", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("order_year", pa.int64(), nullable=False),
        pa.field("order_month", pa.int64(), nullable=False),
        pa.field("processed_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


@dataclass(frozen=True)
class ParquetTransformResult:
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duplicates_removed: int
    parquet_keys: list[str]
    quarantine_df: pd.DataFrame


def _read_raw_object(key: str, raw_bytes: bytes) -> pd.DataFrame:
    filename = Path(key).name
    suffix = Path(key).suffix.lower()

    if suffix == ".csv":
        df = pd.read_csv(io.BytesIO(raw_bytes), dtype=str, keep_default_na=True)
        source_format = "csv"
    elif suffix == ".json":
        text = raw_bytes.decode("utf-8").strip()
        if text.startswith("["):
            records = json.loads(text)
        else:
            records = [json.loads(line) for line in text.splitlines() if line.strip()]
        df = pd.DataFrame(records).astype(str)
        source_format = "json"
    else:
        raise ValueError(f"Extensión no soportada en zona raw: {key}")

    df.columns = [c.strip().lower() for c in df.columns]
    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"El objeto '{key}' no contiene columnas obligatorias: {missing}")

    df = df[list(REQUIRED_COLUMNS)].copy()
    df["source_format"] = source_format
    df["source_file"] = filename
    return df


def _clean_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.replace({"": pd.NA, "nan": pd.NA, "None": pd.NA, "NULL": pd.NA})


def clean_and_validate_orders(raw_df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, int]:
    """Limpia, valida y deduplica pedidos provenientes de CSV y JSON."""
    if raw_df.empty:
        return pd.DataFrame(), pd.DataFrame(), 0

    df = raw_df.copy()
    text_fields = (
        "order_id",
        "customer_id",
        "product_id",
        "product_name",
        "category",
        "channel",
        "currency",
    )
    for col in text_fields:
        df[col] = _clean_text(df[col])

    for col in ("order_id", "customer_id", "product_id", "currency"):
        df[col] = df[col].str.upper()

    df["category"] = df["category"].str.lower()
    df["channel"] = df["channel"].str.lower()

    parsed_date = pd.to_datetime(
        df["order_date"].astype("string").str.strip(),
        format="%Y-%m-%d",
        errors="coerce",
    )
    quantity_num = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price_num = pd.to_numeric(df["unit_price"], errors="coerce")

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add_reason(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(~mask, reasons.where(reasons == "", reasons + "; ") + msg)

    for col in text_fields:
        _add_reason(df[col].isna(), f"missing_{col}")

    _add_reason(parsed_date.isna(), "invalid_order_date")
    _add_reason(
        quantity_num.isna() | (quantity_num <= 0) | (quantity_num % 1 != 0),
        "invalid_quantity",
    )
    _add_reason(unit_price_num.isna() | (unit_price_num <= 0), "invalid_unit_price")

    invalid_mask = reasons != ""
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.reset_index(drop=True)

    valid_df = df.loc[~invalid_mask].copy()
    valid_df["order_date"] = parsed_date.loc[~invalid_mask].dt.date
    valid_df["quantity"] = quantity_num.loc[~invalid_mask].astype("int64")
    valid_df["unit_price"] = unit_price_num.loc[~invalid_mask].round(2).astype("float64")
    valid_df["total_amount"] = (valid_df["quantity"] * valid_df["unit_price"]).round(2)
    valid_df["order_year"] = parsed_date.loc[~invalid_mask].dt.year.astype("int64")
    valid_df["order_month"] = parsed_date.loc[~invalid_mask].dt.month.astype("int64")
    valid_df["processed_at"] = datetime.now(timezone.utc)

    before_dedup = len(valid_df)
    valid_df = valid_df.drop_duplicates(subset=["order_id"], keep="last").reset_index(drop=True)
    duplicates_removed = before_dedup - len(valid_df)

    return valid_df, quarantine_df, duplicates_removed


def transform_raw_to_parquet(
    storage: StorageBackend,
    raw_prefix: str = "raw",
    processed_prefix: str = "processed",
    compression: str = "snappy",
) -> ParquetTransformResult:
    """Lee CSV/JSON de `raw/orders/`, transforma con PyArrow y guarda Parquet particionado."""
    raw_keys = [
        k for k in storage.list_keys(f"{raw_prefix.strip('/')}/orders")
        if Path(k).suffix.lower() in {".csv", ".json"}
    ]
    if not raw_keys:
        raise FileNotFoundError(f"No hay archivos CSV/JSON en '{raw_prefix}/orders'.")

    frames = [_read_raw_object(key, storage.download_bytes(key)) for key in raw_keys]
    raw_df = pd.concat(frames, ignore_index=True)

    valid_df, quarantine_df, duplicates_removed = clean_and_validate_orders(raw_df)

    # Limpieza idempotente de particiones previas antes de reescribir el snapshot procesado
    processed_orders_prefix = f"{processed_prefix.strip('/')}/orders"
    storage.delete_prefix(processed_orders_prefix)

    parquet_keys: list[str] = []
    if not valid_df.empty:
        grouped = valid_df.groupby(["category", "order_year", "order_month"], sort=True)
        for (category, year, month), group_df in grouped:
            table = pa.Table.from_pandas(
                group_df,
                schema=PARQUET_SCHEMA,
                preserve_index=False,
            )
            buffer = io.BytesIO()
            pq.write_table(table, buffer, compression=compression)

            key = (
                f"{processed_orders_prefix}/"
                f"category={category}/order_year={year}/order_month={int(month):02d}/"
                f"part-00000.parquet"
            )
            storage.upload_bytes(key, buffer.getvalue(), content_type="application/octet-stream")
            parquet_keys.append(key)
            logger.info("Parquet escrito (%d filas): %s", len(group_df), key)

    logger.info(
        "Transformación PyArrow completada: leídas=%d | válidas=%d | cuarentena=%d | duplicados=%d | particiones_parquet=%d",
        len(raw_df),
        len(valid_df),
        len(quarantine_df),
        duplicates_removed,
        len(parquet_keys),
    )

    return ParquetTransformResult(
        rows_read=len(raw_df),
        rows_valid=len(valid_df),
        rows_quarantined=len(quarantine_df),
        duplicates_removed=duplicates_removed,
        parquet_keys=parquet_keys,
        quarantine_df=quarantine_df,
    )


def save_quarantine(quarantine_df: pd.DataFrame, quarantine_dir: Path, run_id: str) -> Path | None:
    """Exporta registros rechazados a CSV local para auditoría."""
    if quarantine_df.empty:
        return None
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    path = quarantine_dir / f"quarantine_{run_id}.csv"
    quarantine_df.to_csv(path, index=False)
    logger.warning("Registros en cuarentena (%d): %s", len(quarantine_df), path)
    return path
