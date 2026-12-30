"""Transformación con PyArrow: lee CSV/JSON de `raw/`, valida y escribe Parquet particionado."""

from __future__ import annotations

import csv
import io
import json
import math
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    from portfolio_fast_core import (
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None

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

# Esquema del payload Parquet. Las columnas de partición Hive
# (`category`, `order_year`, `order_month`) se codifican únicamente en la ruta
# para cumplir con el requisito de Hive partitioning de BigQuery.
PARTITION_COLUMNS: tuple[str, ...] = ("category", "order_year", "order_month")

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.date32(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("product_name", pa.string(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("quantity", pa.int64(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("total_amount", pa.float64(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("source_format", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("processed_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)

# Allowlist estricta para valores de partición Hive (previene Path Injection / CWE-22)
SAFE_PARTITION_VALUE_RE = re.compile(r"^[a-z0-9_-]{1,50}$")
FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})
MAX_INT64: int = (1 << 63) - 1
_MIN_QUANTITY_DEC: Decimal = Decimal(1)
_MAX_QUANTITY_DEC: Decimal = Decimal(MAX_INT64)


def _parse_valid_quantity(value: object) -> int | None:
    """Valida quantity como entero finito en [1, 2**63 - 1] vía Decimal antes de castear a int64.

    Rechaza booleanos, valores fraccionarios, NaN/Inf y desbordamientos (ej. 1e20 o 2**63)
    para evitar silent wraparound hacia INT64_MIN (-9223372036854775808).
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, np.integer)):
        qty = int(value)
        return qty if 1 <= qty <= MAX_INT64 else None
    if isinstance(value, (float, np.floating)):
        fval = float(value)
        if not math.isfinite(fval):
            return None
        dec = Decimal(str(fval))
    elif isinstance(value, Decimal):
        dec = value
    else:
        if pd.isna(value):
            return None
        text = str(value).strip()
        if not text or text.lower() in NULL_SENTINELS:
            return None
        try:
            dec = Decimal(text)
        except InvalidOperation:
            return None

    if not dec.is_finite() or dec < _MIN_QUANTITY_DEC or dec > _MAX_QUANTITY_DEC:
        return None
    if dec != dec.to_integral_value():
        return None
    return int(dec)


def sanitize_csv_value(value: object) -> object:
    """Mitiga CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
    if pd.isna(value):
        return value
    text = str(value)
    if _sanitize_csv_value_rs is not None:
        return _sanitize_csv_value_rs(text)
    stripped = text.lstrip()
    if (text and text[0] in FORMULA_PREFIXES) or (stripped and stripped[0] in FORMULA_PREFIXES):
        if text == stripped and SAFE_NEGATIVE_NUM_RE.match(stripped):
            return text
        return f"'{text}"
    return text


@dataclass(frozen=True)
class ParquetTransformResult:
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duplicates_removed: int
    parquet_keys: list[str]
    quarantine_df: pd.DataFrame


def _parse_json_records(text: str, key: str) -> list[dict[str, object]]:
    """Parsea JSON en arreglo, objeto único (multilínea/pretty-printed) o JSONL/objetos concatenados."""
    if not text:
        return []
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        # Soporta JSONL/NDJSON y múltiples objetos JSON pretty-printed en varias líneas
        decoder = json.JSONDecoder()
        records: list[dict[str, object]] = []
        idx = 0
        length = len(text)
        try:
            while idx < length:
                while idx < length and text[idx].isspace():
                    idx += 1
                if idx >= length:
                    break
                obj, next_idx = decoder.raw_decode(text, idx)
                if not isinstance(obj, dict):
                    raise ValueError(
                        f"Elemento JSON no es un objeto en '{key}' (posición {idx})."
                    )
                records.append(obj)
                idx = next_idx
        except (json.JSONDecodeError, RecursionError) as exc:
            raise ValueError(
                f"JSON malformado o demasiado profundo (CWE-674) en '{key}': {type(exc).__name__}"
            ) from exc
        return records
    except RecursionError as exc:
        raise ValueError(
            f"JSON malformado o demasiado profundo (CWE-674) en '{key}': {type(exc).__name__}"
        ) from exc

    if isinstance(parsed, dict):
        return [parsed]
    if isinstance(parsed, list):
        if not all(isinstance(item, dict) for item in parsed):
            raise ValueError(f"Todos los elementos del arreglo JSON en '{key}' deben ser objetos.")
        return parsed
    raise ValueError(f"Estructura JSON no soportada en '{key}': se esperaba objeto o arreglo de objetos.")


def _read_raw_object(key: str, raw_bytes: bytes) -> pd.DataFrame:
    filename = Path(key).name
    suffix = Path(key).suffix.lower()

    if suffix == ".csv":
        if not raw_bytes.strip():
            return pd.DataFrame(columns=[*REQUIRED_COLUMNS, "source_format", "source_file"])
        reader = csv.reader(io.StringIO(raw_bytes.decode("utf-8-sig")))
        raw_header = next(reader, None)
        if raw_header:
            expected_cols = len(raw_header)
            for line_no, row in enumerate(reader, start=2):
                if not row or not any(cell.strip() for cell in row):
                    continue
                if len(row) > expected_cols:
                    raise ValueError(
                        f"El objeto CSV '{key}' contiene columnas sobrantes en la fila "
                        f"{line_no} (esperadas={expected_cols}, encontradas={len(row)})."
                    )
            norm_hdr = [c.strip().lower() for c in raw_header]
            seen_hdr: set[str] = set()
            dup_hdr = sorted({c for c in norm_hdr if c in seen_hdr or seen_hdr.add(c)})
            if dup_hdr:
                raise ValueError(f"Columnas duplicadas tras normalizar en '{key}': {dup_hdr}")
        df = pd.read_csv(
            io.BytesIO(raw_bytes),
            dtype=str,
            encoding="utf-8-sig",
            keep_default_na=True,
            index_col=False,
            on_bad_lines="error",
        )
        source_format = "csv"
    elif suffix == ".json":
        text = raw_bytes.decode("utf-8-sig").strip()
        records = _parse_json_records(text, key)

        if not records:
            empty = pd.DataFrame(columns=[*REQUIRED_COLUMNS, "source_format", "source_file"])
            return empty
        df = pd.DataFrame(records, dtype=object)
        source_format = "json"
    else:
        raise ValueError(f"Extensión no soportada en zona raw: {key}")

    normalized = [c.strip().lower() for c in df.columns]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas duplicadas tras normalizar en '{key}': {dups}")
    df.columns = normalized
    missing = [col for col in REQUIRED_COLUMNS if col not in df.columns]
    if missing:
        raise ValueError(f"El objeto '{key}' no contiene columnas obligatorias: {missing}")

    df = df[list(REQUIRED_COLUMNS)].copy()
    df["source_format"] = source_format
    df["source_file"] = filename
    return df


def _clean_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    is_null_sentinel = cleaned.str.lower().isin(NULL_SENTINELS)
    return cleaned.mask(is_null_sentinel, pd.NA)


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
    parsed_quantities: list[int | None] = [_parse_valid_quantity(v) for v in df["quantity"]]
    invalid_quantity_mask = pd.Series(
        [q is None for q in parsed_quantities],
        index=df.index,
        dtype="bool",
    )
    unit_price_num = pd.to_numeric(df["unit_price"], errors="coerce")
    unit_price_rounded = unit_price_num.round(2)

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add_reason(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(~mask, reasons.where(reasons == "", reasons + "; ") + msg)

    for col in text_fields:
        _add_reason(df[col].isna(), f"missing_{col}")

    _add_reason(
        df["category"].notna() & ~df["category"].str.match(SAFE_PARTITION_VALUE_RE, na=False),
        "invalid_category_format",
    )
    _add_reason(parsed_date.isna(), "invalid_order_date")
    _add_reason(invalid_quantity_mask, "invalid_quantity")
    _add_reason(
        unit_price_num.isna()
        | ~np.isfinite(unit_price_num)
        | (unit_price_num <= 0)
        | (unit_price_rounded <= 0),
        "invalid_unit_price",
    )

    invalid_mask = reasons != ""
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.drop_duplicates().reset_index(drop=True)

    valid_df = df.loc[~invalid_mask].copy()
    valid_quantities = [
        q for q, is_inv in zip(parsed_quantities, invalid_mask.tolist()) if not is_inv and q is not None
    ]
    valid_df["order_date"] = parsed_date.loc[~invalid_mask].dt.date
    valid_df["quantity"] = pd.Series(valid_quantities, index=valid_df.index, dtype="int64")
    valid_df["unit_price"] = unit_price_rounded.loc[~invalid_mask].astype("float64")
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
    max_file_size_mb: int = 100,
) -> ParquetTransformResult:
    """Lee CSV/JSON de `raw/orders/`, transforma con PyArrow y guarda Parquet particionado."""
    raw_keys = [
        k for k in storage.list_keys(f"{raw_prefix.strip('/')}/orders")
        if Path(k).suffix.lower() in {".csv", ".json"}
    ]
    if not raw_keys:
        raise FileNotFoundError(f"No hay archivos CSV/JSON en '{raw_prefix}/orders'.")

    max_bytes = max_file_size_mb * 1024 * 1024
    frames: list[pd.DataFrame] = []
    for key in raw_keys:
        raw_bytes = storage.download_bytes(key)
        if len(raw_bytes) > max_bytes:
            raise ValueError(
                f"El objeto raw '{key}' excede el límite permitido de {max_file_size_mb} MB."
            )
        frames.append(_read_raw_object(key, raw_bytes))
    raw_df = pd.concat(frames, ignore_index=True)

    valid_df, quarantine_df, duplicates_removed = clean_and_validate_orders(raw_df)

    # Escritura segura en dos fases (nunca borrar datos procesados previos antes de terminar de escribir los nuevos):
    # 1) Serializar todas las particiones Parquet en memoria (si falla Arrow/Parquet, el snapshot previo queda intacto).
    # 2) Subir todos los nuevos objetos Parquet atómicamente.
    # 3) Solo tras completar 100% de las escrituras, eliminar las particiones obsoletas que ya no existen.
    processed_orders_prefix = f"{processed_prefix.strip('/')}/orders"
    existing_keys = set(storage.list_keys(processed_orders_prefix))

    staged_partitions: list[tuple[str, bytes, int]] = []
    payload_columns = [field.name for field in PARQUET_SCHEMA]
    if not valid_df.empty:
        grouped = valid_df.groupby(list(PARTITION_COLUMNS), sort=True)
        for (category, year, month), group_df in grouped:
            table = pa.Table.from_pandas(
                group_df[payload_columns],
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
            staged_partitions.append((key, buffer.getvalue(), len(group_df)))

    parquet_keys: list[str] = []
    for key, payload_bytes, row_cnt in staged_partitions:
        storage.upload_bytes(key, payload_bytes, content_type="application/octet-stream")
        parquet_keys.append(key)
        logger.info("Parquet escrito (%d filas): %s", row_cnt, key)

    written_set = set(parquet_keys)
    obsolete_keys = sorted(existing_keys - written_set)
    for old_key in obsolete_keys:
        if hasattr(storage, "delete_key"):
            storage.delete_key(old_key)
        else:  # pragma: no cover - compatibilidad con backends mock simples
            storage.delete_prefix(old_key)
    if obsolete_keys:
        logger.info("Particiones obsoletas purgadas tras escritura exitosa: %d", len(obsolete_keys))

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
    """Exporta registros rechazados a CSV local sanitizado contra CSV Formula Injection."""
    if quarantine_df.empty:
        return None
    if not re.match(r"^[A-Za-z0-9_-]{1,64}$", run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    root = quarantine_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    path = (root / f"quarantine_{run_id}.csv").resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Ruta de cuarentena fuera de directorio permitido: '{run_id}'")
    safe_df = quarantine_df.drop_duplicates().copy()
    for col in safe_df.columns:
        if _sanitize_csv_batch_rs is not None:
            mask = safe_df[col].notna()
            if mask.any():
                safe_df[col] = safe_df[col].astype("object")
                safe_df.loc[mask, col] = _sanitize_csv_batch_rs(
                    [str(v) for v in safe_df.loc[mask, col]]
                )
        else:
            safe_df[col] = safe_df[col].map(sanitize_csv_value)
    safe_df.to_csv(path, index=False)
    logger.warning("Registros en cuarentena (%d): %s", len(quarantine_df), path)
    return path
