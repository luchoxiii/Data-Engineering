"""Módulo de transformación, limpieza, validación de calidad y cuarentena."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

from retail_etl.logger import get_logger

logger = get_logger(__name__)

REQUIRED_STRING_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "store_id",
    "customer_id",
    "product_id",
    "product_name",
    "category",
    "payment_method",
)

UPPERCASE_ID_FIELDS: tuple[str, ...] = (
    "transaction_id",
    "store_id",
    "customer_id",
    "product_id",
)

OUTPUT_COLUMNS: list[str] = [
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
    "total_amount",
    "payment_method",
    "source_file",
]


@dataclass(frozen=True)
class TransformResult:
    valid_df: pd.DataFrame
    quarantine_df: pd.DataFrame
    rows_read: int
    duplicates_removed: int


MAX_FIELD_LENGTHS: dict[str, int] = {
    "transaction_id": 50,
    "store_id": 30,
    "customer_id": 50,
    "product_id": 50,
    "product_name": 150,
    "category": 80,
    "payment_method": 40,
}

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r")

NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})


def sanitize_csv_value(value: object) -> object:
    """Mitiga CSV Formula Injection (OWASP CWE-1236), incluso con espacios previos."""
    if pd.isna(value):
        return value
    text = str(value)
    stripped = text.lstrip(" ")
    if stripped and stripped[0] in FORMULA_PREFIXES:
        # Evita alterar números negativos legítimos como "-2" o "-10.5"
        if stripped[0] == "-":
            try:
                float(stripped)
                return text
            except ValueError:
                pass
        return f"'{text}"
    return text


def _clean_text_series(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    is_null_sentinel = cleaned.str.lower().isin(NULL_SENTINELS)
    return cleaned.mask(is_null_sentinel, pd.NA)


def transform_sales(raw_df: pd.DataFrame) -> TransformResult:
    """Limpia, normaliza, valida y deduplica un DataFrame crudo de ventas.

    Los registros que incumplen reglas de calidad se separan en `quarantine_df`
    junto con la columna `rejection_reason` detallando todos los motivos.
    """
    rows_read = len(raw_df)
    if rows_read == 0:
        empty_valid = pd.DataFrame(columns=OUTPUT_COLUMNS)
        empty_quarantine = pd.DataFrame(columns=[*raw_df.columns, "rejection_reason"])
        return TransformResult(
            valid_df=empty_valid,
            quarantine_df=empty_quarantine,
            rows_read=0,
            duplicates_removed=0,
        )

    df = raw_df.copy()

    # 1. Normalización de campos de texto
    for col in REQUIRED_STRING_FIELDS:
        df[col] = _clean_text_series(df[col])

    for col in UPPERCASE_ID_FIELDS:
        df[col] = df[col].str.upper()

    df["category"] = df["category"].str.title()
    df["payment_method"] = df["payment_method"].str.lower()
    df["source_file"] = _clean_text_series(df["source_file"]).fillna("unknown")

    # 2. Parseo de fecha y campos numéricos
    parsed_date = pd.to_datetime(
        df["sale_date"].astype("string").str.strip(),
        format="%Y-%m-%d",
        errors="coerce",
    )

    quantity_num = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price_num = pd.to_numeric(df["unit_price"], errors="coerce")

    discount_clean = _clean_text_series(df["discount_pct"]).fillna("0")
    discount_num = pd.to_numeric(discount_clean, errors="coerce")

    # 3. Evaluación de reglas de calidad por fila
    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add_reason(mask: pd.Series, message: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(
                ~mask,
                reasons.where(reasons == "", reasons + "; ") + message,
            )

    for col in REQUIRED_STRING_FIELDS:
        _add_reason(df[col].isna(), f"missing_{col}")
        max_len = MAX_FIELD_LENGTHS[col]
        _add_reason(df[col].str.len().fillna(0) > max_len, f"too_long_{col}")

    _add_reason(parsed_date.isna(), "invalid_sale_date")
    _add_reason(
        quantity_num.isna() | ~np.isfinite(quantity_num) | (quantity_num <= 0) | (quantity_num % 1 != 0),
        "invalid_quantity",
    )
    _add_reason(
        unit_price_num.isna() | ~np.isfinite(unit_price_num) | (unit_price_num <= 0),
        "invalid_unit_price",
    )
    _add_reason(
        discount_num.isna() | ~np.isfinite(discount_num) | (discount_num < 0) | (discount_num > 100),
        "invalid_discount_pct",
    )

    invalid_mask = reasons != ""

    # 4. Separación de cuarentena
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.reset_index(drop=True)

    # 5. Construcción del DataFrame válido
    valid_df = df.loc[~invalid_mask].copy()
    valid_df["sale_date"] = parsed_date.loc[~invalid_mask].dt.date
    valid_df["quantity"] = quantity_num.loc[~invalid_mask].astype(int)
    valid_df["unit_price"] = unit_price_num.loc[~invalid_mask].round(2)
    valid_df["discount_pct"] = discount_num.loc[~invalid_mask].round(2)
    valid_df["total_amount"] = (
        valid_df["quantity"]
        * valid_df["unit_price"]
        * (1.0 - valid_df["discount_pct"] / 100.0)
    ).round(2)

    # 6. Deduplicación por clave natural (conserva la última aparición)
    before_dedup = len(valid_df)
    valid_df = valid_df.drop_duplicates(subset=["transaction_id"], keep="last")
    duplicates_removed = before_dedup - len(valid_df)

    valid_df = valid_df[OUTPUT_COLUMNS].reset_index(drop=True)

    logger.info(
        "Transformación completada: leídas=%d | válidas=%d | cuarentena=%d | duplicados_eliminados=%d",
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


def save_quarantine(
    quarantine_df: pd.DataFrame, quarantine_dir: Path, run_id: str
) -> Path | None:
    """Guarda los registros rechazados en CSV para auditoría y reprocesamiento."""
    if quarantine_df.empty:
        return None
    if not run_id or any(ch in run_id for ch in ("/", "\\", "..", "\x00")):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")

    root = quarantine_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    output_path = (root / f"quarantine_{run_id}.csv").resolve()
    if not output_path.is_relative_to(root):
        raise ValueError(f"Ruta de cuarentena fuera de directorio permitido: '{run_id}'")
    safe_df = quarantine_df.copy()
    for col in safe_df.columns:
        safe_df[col] = safe_df[col].map(sanitize_csv_value)
    safe_df.to_csv(output_path, index=False)
    logger.warning(
        "Se enviaron %d registros inválidos a cuarentena: %s",
        len(quarantine_df),
        output_path,
    )
    return output_path
