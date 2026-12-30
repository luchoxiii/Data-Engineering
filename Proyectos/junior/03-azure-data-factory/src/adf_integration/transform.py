"""Validación, limpieza y cuarentena sanitizada contra CSV Formula Injection (OWASP A03)."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import date
from pathlib import Path
import re

import numpy as np
import pandas as pd

from adf_integration.logger import get_logger

logger = get_logger(__name__)

REQUIRED_COLUMNS: tuple[str, ...] = (
    "sale_id",
    "sale_date",
    "region",
    "store_code",
    "product_sku",
    "quantity",
    "unit_price",
)

MAX_FIELD_LENGTHS: dict[str, int] = {
    "sale_id": 50,
    "region": 50,
    "store_code": 30,
    "product_sku": 50,
}
MAX_INT32: int = 2_147_483_647
MAX_UNIT_PRICE: float = 9_999_999_999.99
MAX_TOTAL_AMOUNT: float = 999_999_999_999.99

NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})
FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")


@dataclass(frozen=True)
class TransformResult:
    valid_df: pd.DataFrame
    quarantine_df: pd.DataFrame
    rows_read: int
    duplicates_removed: int


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
    if pd.isna(value):
        return value
    text = str(value)
    stripped = text.lstrip()
    if (text and text[0] in FORMULA_PREFIXES) or (stripped and stripped[0] in FORMULA_PREFIXES):
        if text == stripped and SAFE_NEGATIVE_NUM_RE.match(stripped):
            return text
        return f"'{text}"
    return text


def _clean_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.mask(cleaned.str.lower().isin(NULL_SENTINELS), pd.NA)


def transform_sales_csv(
    csv_path: Path,
    processing_date: date,
    source_adls_path: str,
) -> TransformResult:
    """Lee el CSV desde ADLS raw, valida reglas de calidad y deduplica por sale_id."""
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        raw_header = next(reader, None)
        if not raw_header:
            raise ValueError(f"CSV vacío sin encabezados: '{csv_path.name}'")
        expected_cols = len(raw_header)
        for line_no, row in enumerate(reader, start=2):
            if not row or not any(cell.strip() for cell in row):
                continue
            if len(row) > expected_cols:
                raise ValueError(
                    f"El CSV '{csv_path.name}' contiene columnas sobrantes en la fila "
                    f"{line_no} (esperadas={expected_cols}, encontradas={len(row)})."
                )
    normalized = [c.strip().lower() for c in raw_header]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas duplicadas tras normalizar en '{csv_path.name}': {dups}")
    raw_df = pd.read_csv(
        csv_path,
        dtype=str,
        encoding="utf-8-sig",
        keep_default_na=True,
        index_col=False,
        on_bad_lines="error",
    )
    raw_df.columns = normalized

    missing = [col for col in REQUIRED_COLUMNS if col not in raw_df.columns]
    if missing:
        raise ValueError(f"Columnas obligatorias faltantes en '{csv_path.name}': {missing}")

    rows_read = len(raw_df)
    df = raw_df[list(REQUIRED_COLUMNS)].copy()

    for col in ("sale_id", "region", "store_code", "product_sku"):
        df[col] = _clean_text(df[col])

    df["sale_id"] = df["sale_id"].str.upper()
    df["store_code"] = df["store_code"].str.upper()
    df["product_sku"] = df["product_sku"].str.upper()
    df["region"] = df["region"].str.title()

    parsed_date = pd.to_datetime(
        df["sale_date"].astype("string").str.strip(), format="%Y-%m-%d", errors="coerce"
    )
    qty = pd.to_numeric(df["quantity"], errors="coerce")
    price = pd.to_numeric(df["unit_price"], errors="coerce")
    price_rounded = price.round(2)

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add_reason(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(~mask, reasons.where(reasons == "", reasons + "; ") + msg)

    for col in ("sale_id", "region", "store_code", "product_sku"):
        _add_reason(df[col].isna(), f"missing_{col}")
        _add_reason(df[col].str.len().fillna(0) > MAX_FIELD_LENGTHS[col], f"too_long_{col}")

    _add_reason(parsed_date.isna(), "invalid_sale_date")
    _add_reason(
        qty.isna() | ~np.isfinite(qty) | (qty <= 0) | (qty > MAX_INT32) | (qty % 1 != 0),
        "invalid_quantity",
    )
    _add_reason(
        price.isna()
        | ~np.isfinite(price)
        | (price <= 0)
        | (price_rounded <= 0)
        | (price_rounded > MAX_UNIT_PRICE),
        "invalid_unit_price",
    )
    est_total = qty * price_rounded
    _add_reason(
        est_total.notna() & (~np.isfinite(est_total) | (est_total > MAX_TOTAL_AMOUNT)),
        "total_amount_overflow",
    )

    invalid_mask = reasons != ""
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.drop_duplicates().reset_index(drop=True)

    valid_df = df.loc[~invalid_mask].copy()
    valid_df["sale_date"] = parsed_date.loc[~invalid_mask].dt.strftime("%Y-%m-%d")
    valid_df["quantity"] = qty.loc[~invalid_mask].astype(int)
    valid_df["unit_price"] = price_rounded.loc[~invalid_mask]
    valid_df["total_amount"] = (valid_df["quantity"] * valid_df["unit_price"]).round(2)
    valid_df["processing_date"] = processing_date.isoformat()
    valid_df["source_path"] = source_adls_path

    before_dedup = len(valid_df)
    valid_df = (
        valid_df.sort_values("sale_date", kind="mergesort")
        .drop_duplicates(subset=["sale_id"], keep="last")
        .reset_index(drop=True)
    )
    duplicates_removed = before_dedup - len(valid_df)

    logger.info(
        "Transformación completada: leídas=%d | válidas=%d | cuarentena=%d | duplicados=%d",
        rows_read,
        len(valid_df),
        len(quarantine_df),
        duplicates_removed,
    )
    return TransformResult(
        valid_df=valid_df,
        quarantine_df=quarantine_df,
        rows_read=rows_read,
        duplicates_removed=duplicates_removed,
    )


def save_quarantine(quarantine_df: pd.DataFrame, quarantine_dir: Path, run_id: str) -> Path | None:
    if quarantine_df.empty:
        return None
    if not re.match(r"^[A-Za-z0-9_-]{1,64}$", run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    root = quarantine_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    out_path = (root / f"quarantine_{run_id}.csv").resolve()
    if not out_path.is_relative_to(root):
        raise ValueError(f"Ruta de cuarentena fuera de directorio permitido: '{run_id}'")
    safe_df = quarantine_df.drop_duplicates().copy()
    for col in safe_df.columns:
        safe_df[col] = safe_df[col].map(sanitize_csv_value)
    safe_df.to_csv(out_path, index=False)
    logger.warning("Registros en cuarentena (%d): %s", len(quarantine_df), out_path)
    return out_path
