"""Módulo de transformación, limpieza, validación de calidad y cuarentena."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
import re

import numpy as np
import pandas as pd

try:
    from portfolio_fast_core import (
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None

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
MAX_INT32: int = 2_147_483_647
MAX_UNIT_PRICE: float = 9_999_999_999.99
MAX_TOTAL_AMOUNT: float = 999_999_999_999.99
MONEY_QUANTUM: Decimal = Decimal("0.01")
MAX_UNIT_PRICE_DEC: Decimal = Decimal("9999999999.99")
MAX_TOTAL_AMOUNT_DEC: Decimal = Decimal("999999999999.99")

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")

NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})


def _parse_finite_decimal(value: object) -> Decimal | None:
    """Parsea un valor numérico finito a Decimal exacto; retorna None si es inválido o booleano."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, Decimal):
        return value if value.is_finite() else None
    if isinstance(value, (int, np.integer)):
        return Decimal(int(value))
    if isinstance(value, (float, np.floating)):
        fval = float(value)
        if not np.isfinite(fval):
            return None
        return Decimal(str(fval))
    if pd.isna(value):
        return None
    text = str(value).strip()
    if not text or text.lower() in NULL_SENTINELS:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    return dec if dec.is_finite() else None


def _round_money_half_up(value: object) -> float:
    """Aplica redondeo monetario comercial (`ROUND_HALF_UP` a `Decimal("0.01")`).

    Regla monetaria comercial: cualquier empate de medio centavo (.xx5) se redondea
    hacia arriba en magnitud (ej. 2.665 -> 2.67, 1.005 -> 1.01, 2.675 -> 2.68),
    evitando el sesgo de round-half-to-even (banker's rounding) de IEEE-754 float.
    """
    dec = _parse_finite_decimal(value)
    if dec is None:
        return float("nan")
    try:
        return float(dec.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP))
    except InvalidOperation:
        return float("nan")


def _compute_total_amount_half_up(
    quantity: int, unit_price: float, discount_pct: float
) -> float:
    """Calcula `total_amount` en aritmética Decimal exacta con redondeo comercial ROUND_HALF_UP."""
    qty_dec = Decimal(int(quantity))
    price_dec = Decimal(str(unit_price))
    discount_dec = Decimal(str(discount_pct))
    raw_total = qty_dec * price_dec * (Decimal("100") - discount_dec) / Decimal("100")
    return float(raw_total.quantize(MONEY_QUANTUM, rounding=ROUND_HALF_UP))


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
    df["source_file"] = _clean_text_series(df["source_file"]).fillna("unknown").str.slice(0, 255)

    # 2. Parseo de fecha y campos numéricos
    parsed_date = pd.to_datetime(
        df["sale_date"].astype("string").str.strip(),
        format="%Y-%m-%d",
        errors="coerce",
    )

    quantity_num = pd.to_numeric(df["quantity"], errors="coerce")
    unit_price_num = pd.to_numeric(df["unit_price"], errors="coerce")
    # Redondeo monetario comercial (ROUND_HALF_UP a 0.01) en lugar de float round-half-to-even
    unit_price_rounded = pd.Series(
        [_round_money_half_up(v) for v in df["unit_price"]],
        index=df.index,
        dtype="float64",
    )

    discount_clean = _clean_text_series(df["discount_pct"])
    discount_num = pd.to_numeric(discount_clean, errors="coerce")
    discount_rounded = pd.Series(
        [_round_money_half_up(v) for v in discount_clean],
        index=df.index,
        dtype="float64",
    )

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
        quantity_num.isna()
        | ~np.isfinite(quantity_num)
        | (quantity_num <= 0)
        | (quantity_num > MAX_INT32)
        | (quantity_num % 1 != 0),
        "invalid_quantity",
    )
    _add_reason(
        unit_price_num.isna()
        | ~np.isfinite(unit_price_num)
        | (unit_price_num <= 0)
        | unit_price_rounded.isna()
        | (unit_price_rounded <= 0)
        | (unit_price_rounded > MAX_UNIT_PRICE),
        "invalid_unit_price",
    )
    _add_reason(discount_clean.isna(), "missing_discount_pct")
    _add_reason(
        discount_clean.notna()
        & (
            discount_num.isna()
            | ~np.isfinite(discount_num)
            | (discount_num < 0)
            | (discount_num > 100)
            | (discount_rounded < 0)
            | (discount_rounded > 100)
        ),
        "invalid_discount_pct",
    )
    est_total = quantity_num * unit_price_rounded * (1.0 - discount_rounded / 100.0)
    _add_reason(
        est_total.notna() & (~np.isfinite(est_total) | (est_total > MAX_TOTAL_AMOUNT)),
        "total_amount_overflow",
    )

    invalid_mask = reasons != ""

    # 4. Separación de cuarentena (deduplicada para consistencia exacta con el CSV guardado)
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.drop_duplicates().reset_index(drop=True)

    # 5. Construcción del DataFrame válido
    valid_df = df.loc[~invalid_mask].copy()
    valid_df["sale_date"] = parsed_date.loc[~invalid_mask].dt.date
    valid_df["quantity"] = quantity_num.loc[~invalid_mask].astype(int)
    valid_df["unit_price"] = unit_price_rounded.loc[~invalid_mask]
    valid_df["discount_pct"] = discount_rounded.loc[~invalid_mask]
    valid_df["total_amount"] = pd.Series(
        [
            _compute_total_amount_half_up(q, p, d)
            for q, p, d in zip(
                valid_df["quantity"],
                valid_df["unit_price"],
                valid_df["discount_pct"],
            )
        ],
        index=valid_df.index,
        dtype="float64",
    )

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
    if not re.match(r"^[A-Za-z0-9_-]{1,64}$", run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")

    root = quarantine_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    output_path = (root / f"quarantine_{run_id}.csv").resolve()
    if not output_path.is_relative_to(root):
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
    safe_df.to_csv(output_path, index=False)
    logger.warning(
        "Se enviaron %d registros inválidos a cuarentena: %s",
        len(quarantine_df),
        output_path,
    )
    return output_path
