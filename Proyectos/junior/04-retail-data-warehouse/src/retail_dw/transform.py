"""Transformación dimensional, hash PII (SHA-256) y cuarentena anti-CSV Injection."""

from __future__ import annotations

import csv
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pandas as pd

try:
    from portfolio_fast_core import (
        hash_pii_batch as _hash_pii_batch_rs,
        hash_pii_email_rs as _hash_pii_email_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
        sanitize_csv_value_rs as _sanitize_csv_value_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _hash_pii_batch_rs = None
    _hash_pii_email_rs = None
    _sanitize_csv_batch_rs = None
    _sanitize_csv_value_rs = None

from retail_dw.logger import get_logger

logger = get_logger(__name__)

NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})
FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
MAX_DIM_LENGTHS: dict[str, int] = {
    "product_id": 50,
    "product_name": 150,
    "category": 80,
    "brand": 80,
    "customer_id": 50,
    "full_name": 120,
    "segment": 40,
    "city": 80,
    "country": 60,
    "store_id": 30,
    "store_name": 120,
    "region": 60,
    "store_type": 40,
}
MAX_INT32: int = 2_147_483_647
MAX_UNIT_PRICE: float = 9_999_999_999.99
MAX_TOTAL_AMOUNT: float = 999_999_999_999.99


def _truncate_dim_columns(df: pd.DataFrame, columns: tuple[str, ...]) -> pd.DataFrame:
    for col in columns:
        max_len = MAX_DIM_LENGTHS[col]
        df[col] = df[col].astype("string").str.slice(0, max_len)
    return df


@dataclass(frozen=True)
class SalesValidationResult:
    valid_df: pd.DataFrame
    quarantine_df: pd.DataFrame
    rows_read: int


def hash_pii_email(email: str) -> str:
    """Seudonimiza emails con SHA-256 para evitar almacenar PII en claro en el DWH."""
    if _hash_pii_email_rs is not None:
        return _hash_pii_email_rs(email)
    normalized = email.strip().lower().encode("utf-8")
    return hashlib.sha256(normalized).hexdigest()


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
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


def read_checked_csv(csv_path: Path, max_file_size_mb: int = 100) -> pd.DataFrame:
    if not csv_path.exists() or not csv_path.is_file():
        raise FileNotFoundError(f"Archivo operacional no encontrado: {csv_path}")
    size_bytes = csv_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Archivo operacional vacío: {csv_path.name}")
    if size_bytes > max_file_size_mb * 1024 * 1024:
        raise ValueError(
            f"El archivo '{csv_path.name}' excede el límite permitido de {max_file_size_mb} MB."
        )
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        reader = csv.reader(fh)
        raw_header = next(reader, None)
        if not raw_header:
            raise ValueError(f"Archivo operacional vacío sin encabezados: {csv_path.name}")
        expected_cols = len(raw_header)
        for line_no, row in enumerate(reader, start=2):
            if not row or not any(cell.strip() for cell in row):
                continue
            if len(row) > expected_cols:
                raise ValueError(
                    f"El archivo '{csv_path.name}' contiene columnas sobrantes en la fila "
                    f"{line_no} (esperadas={expected_cols}, encontradas={len(row)})."
                )
    normalized = [c.strip().lower() for c in raw_header]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas duplicadas tras normalizar en '{csv_path.name}': {dups}")
    df = pd.read_csv(
        csv_path,
        dtype=str,
        encoding="utf-8-sig",
        keep_default_na=True,
        index_col=False,
        on_bad_lines="error",
    )
    df.columns = normalized
    return df


def _require_columns(df: pd.DataFrame, required: tuple[str, ...], entity: str) -> None:
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Columnas obligatorias faltantes en {entity}: {missing}")


def _clean_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.mask(cleaned.str.lower().isin(NULL_SENTINELS), pd.NA)


def prepare_customers(raw_df: pd.DataFrame) -> pd.DataFrame:
    _require_columns(raw_df, ("customer_id", "full_name", "email", "segment", "city", "country"), "customers")
    df = raw_df.copy()
    for col in ("customer_id", "full_name", "email", "segment", "city", "country"):
        df[col] = _clean_text(df[col])
    before = len(df)
    df = df.dropna(subset=["customer_id", "full_name", "email"]).copy()
    df = df[df["email"].str.contains("@", na=False)].copy()
    if len(df) < before:
        logger.warning("Clientes inválidos descartados en dim_customer: %d", before - len(df))
    df["customer_id"] = df["customer_id"].str.upper()
    if _hash_pii_batch_rs is not None and not df.empty:
        df["email_hash"] = _hash_pii_batch_rs(df["email"].astype(str).tolist())
    else:
        df["email_hash"] = df["email"].map(hash_pii_email)
    df["segment"] = df["segment"].fillna("Regular").str.title()
    df["city"] = df["city"].fillna("Unknown").str.title()
    df["country"] = df["country"].fillna("Unknown").str.title()
    df = _truncate_dim_columns(df, ("customer_id", "full_name", "segment", "city", "country"))
    return df[["customer_id", "full_name", "email_hash", "segment", "city", "country"]].drop_duplicates(
        subset=["customer_id"], keep="last"
    )


def prepare_products(raw_df: pd.DataFrame) -> pd.DataFrame:
    _require_columns(raw_df, ("product_id", "product_name", "category", "brand", "unit_cost"), "products")
    df = raw_df.copy()
    for col in ("product_id", "product_name", "category", "brand"):
        df[col] = _clean_text(df[col])
    raw_cost = _clean_text(df["unit_cost"])
    parsed_cost = pd.to_numeric(raw_cost, errors="coerce")
    has_missing_cost = raw_cost.isna()
    has_valid_cost = (
        raw_cost.notna()
        & parsed_cost.notna()
        & np.isfinite(parsed_cost)
        & (parsed_cost >= 0)
        & (parsed_cost <= MAX_UNIT_PRICE)
    )
    before = len(df)
    valid_rows_mask = (
        df["product_id"].notna()
        & df["product_name"].notna()
        & df["category"].notna()
        & (has_missing_cost | has_valid_cost)
    )
    df = df.loc[valid_rows_mask].copy()
    if len(df) < before:
        logger.warning("Productos inválidos descartados en dim_product: %d", before - len(df))
    df["product_id"] = df["product_id"].str.upper()
    df["category"] = df["category"].str.title()
    df["brand"] = df["brand"].fillna("Generic").str.title()
    df["unit_cost"] = pd.Series(
        [
            None if is_miss else round(float(val), 2)
            for is_miss, val in zip(
                has_missing_cost.loc[valid_rows_mask].tolist(),
                parsed_cost.loc[valid_rows_mask].tolist(),
            )
        ],
        index=df.index,
        dtype="object",
    )
    df = _truncate_dim_columns(df, ("product_id", "product_name", "category", "brand"))
    return df[["product_id", "product_name", "category", "brand", "unit_cost"]].drop_duplicates(
        subset=["product_id"], keep="last"
    )


def prepare_stores(raw_df: pd.DataFrame) -> pd.DataFrame:
    _require_columns(raw_df, ("store_id", "store_name", "region", "city", "store_type"), "stores")
    df = raw_df.copy()
    for col in ("store_id", "store_name", "region", "city", "store_type"):
        df[col] = _clean_text(df[col])
    df = df.dropna(subset=["store_id", "store_name", "region"]).copy()
    df["store_id"] = df["store_id"].str.upper()
    df["city"] = df["city"].fillna("Unknown").str.title()
    df["store_type"] = df["store_type"].fillna("Standard").str.title()
    df = _truncate_dim_columns(df, ("store_id", "store_name", "region", "city", "store_type"))
    return df[["store_id", "store_name", "region", "city", "store_type"]].drop_duplicates(
        subset=["store_id"], keep="last"
    )


def _resolve_unit_cost(
    product_id: str, product_costs: dict[str, float | None]
) -> float | None:
    """Resuelve el costo unitario distinguiendo `0.0` explícito de costo faltante/desconocido (`None`)."""
    if product_id not in product_costs:
        return None
    raw_cost = product_costs[product_id]
    if raw_cost is None or isinstance(raw_cost, bool):
        return None
    try:
        if pd.isna(raw_cost):
            return None
        cost_val = float(raw_cost)
    except (TypeError, ValueError):
        return None
    if not np.isfinite(cost_val) or cost_val < 0:
        return None
    return round(cost_val, 2)


def validate_sales_facts(
    raw_df: pd.DataFrame,
    valid_product_ids: set[str],
    valid_customer_ids: set[str],
    valid_store_ids: set[str],
    product_costs: dict[str, float | None],
) -> SalesValidationResult:
    """Valida reglas de calidad e integridad referencial antes de cargar fact_sales."""
    rows_read = len(raw_df)
    if rows_read == 0:
        return SalesValidationResult(pd.DataFrame(), pd.DataFrame(), 0)

    _require_columns(
        raw_df,
        ("sale_id", "sale_date", "product_id", "customer_id", "store_id", "quantity", "unit_price", "discount_pct", "updated_at"),
        "sales",
    )
    df = raw_df.copy()
    for col in ("sale_id", "product_id", "customer_id", "store_id"):
        df[col] = _clean_text(df[col]).str.upper()

    sale_date = pd.to_datetime(df["sale_date"].astype("string").str.strip(), format="%Y-%m-%d", errors="coerce")
    updated_at = pd.to_datetime(
        df["updated_at"].astype("string").str.strip(),
        format="ISO8601",
        utc=True,
        errors="coerce",
    )
    qty = pd.to_numeric(df["quantity"], errors="coerce")
    price = pd.to_numeric(df["unit_price"], errors="coerce")
    price_rounded = price.round(2)
    discount = pd.to_numeric(_clean_text(df["discount_pct"]).fillna("0"), errors="coerce")
    discount_rounded = discount.round(2)

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(~mask, reasons.where(reasons == "", reasons + "; ") + msg)

    _add(df["sale_id"].isna() | (df["sale_id"].str.len().fillna(0) > 50), "invalid_sale_id")
    _add(sale_date.isna(), "invalid_sale_date")
    _add(updated_at.isna(), "invalid_updated_at")
    _add(~df["product_id"].isin(valid_product_ids), "unknown_product_id")
    _add(~df["customer_id"].isin(valid_customer_ids), "unknown_customer_id")
    _add(~df["store_id"].isin(valid_store_ids), "unknown_store_id")
    _add(
        qty.isna() | ~np.isfinite(qty) | (qty <= 0) | (qty > MAX_INT32) | (qty % 1 != 0),
        "invalid_quantity",
    )
    _add(
        price.isna()
        | ~np.isfinite(price)
        | (price <= 0)
        | (price_rounded <= 0)
        | (price_rounded > MAX_UNIT_PRICE),
        "invalid_unit_price",
    )
    _add(
        discount.isna()
        | ~np.isfinite(discount)
        | (discount < 0)
        | (discount > 100)
        | (discount_rounded < 0)
        | (discount_rounded > 100),
        "invalid_discount_pct",
    )
    est_gross = qty * price_rounded
    _add(
        est_gross.notna() & (~np.isfinite(est_gross) | (est_gross > MAX_TOTAL_AMOUNT)),
        "amount_overflow",
    )

    invalid_mask = reasons != ""
    quarantine_df = raw_df.loc[invalid_mask].copy()
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.drop_duplicates().reset_index(drop=True)

    valid_df = df.loc[~invalid_mask].copy()
    if not valid_df.empty:
        valid_df["sale_date"] = sale_date.loc[~invalid_mask].dt.date
        valid_df["date_sk"] = sale_date.loc[~invalid_mask].dt.strftime("%Y%m%d").astype(int)
        valid_df["quantity"] = qty.loc[~invalid_mask].astype(int)
        valid_df["unit_price"] = price_rounded.loc[~invalid_mask]
        valid_df["discount_pct"] = discount_rounded.loc[~invalid_mask]
        valid_df["gross_amount"] = (valid_df["quantity"] * valid_df["unit_price"]).round(2)
        valid_df["net_amount"] = (
            valid_df["gross_amount"] * (1.0 - valid_df["discount_pct"] / 100.0)
        ).round(2)
        unit_costs: list[float | None] = []
        cost_amounts: list[float | None] = []
        margin_amounts: list[float | None] = []
        margin_completes: list[bool] = []
        for pid, q_val, net_val in zip(
            valid_df["product_id"].astype(str).tolist(),
            valid_df["quantity"].tolist(),
            valid_df["net_amount"].tolist(),
        ):
            resolved_cost = _resolve_unit_cost(pid, product_costs)
            unit_costs.append(resolved_cost)
            if resolved_cost is None:
                cost_amounts.append(None)
                margin_amounts.append(None)
                margin_completes.append(False)
            else:
                total_cost = round(int(q_val) * resolved_cost, 2)
                cost_amounts.append(total_cost)
                margin_amounts.append(round(float(net_val) - total_cost, 2))
                margin_completes.append(True)
        valid_df["unit_cost"] = pd.Series(unit_costs, index=valid_df.index, dtype="object")
        valid_df["cost_amount"] = pd.Series(cost_amounts, index=valid_df.index, dtype="object")
        valid_df["margin_amount"] = pd.Series(margin_amounts, index=valid_df.index, dtype="object")
        valid_df["margin_complete"] = pd.Series(margin_completes, index=valid_df.index, dtype="bool")
        valid_df["source_updated_at"] = updated_at.loc[~invalid_mask].dt.strftime(
            "%Y-%m-%dT%H:%M:%S.%fZ"
        )
        # Ordenar por timestamp completo (con microsegundos) antes de deduplicar para conservar siempre la versión más reciente
        valid_df = (
            valid_df.sort_values("source_updated_at", kind="mergesort")
            .drop_duplicates(subset=["sale_id"], keep="last")
            .reset_index(drop=True)
        )

    logger.info(
        "Validación de hechos: leídas=%d | válidas=%d | cuarentena=%d",
        rows_read,
        len(valid_df),
        len(quarantine_df),
    )
    return SalesValidationResult(valid_df=valid_df, quarantine_df=quarantine_df, rows_read=rows_read)


def save_quarantine(quarantine_df: pd.DataFrame, quarantine_dir: Path, run_id: str) -> Path | None:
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
    logger.warning("Registros de ventas en cuarentena (%d): %s", len(quarantine_df), path)
    return path
