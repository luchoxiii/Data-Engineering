"""Capa Silver: limpieza, hash PII, cuarentena sanitizada y ACID MERGE en Delta Lake."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from lakehouse.config import LakehouseConfig
from lakehouse.logger import get_logger
from lakehouse.security import hash_pii_email, safe_table_path, sanitize_csv_value

logger = get_logger(__name__)

NULL_SENTINELS: frozenset[str] = frozenset({"", "nan", "none", "null", "n/a", "na"})
VALID_STATUSES: frozenset[str] = frozenset({"COMPLETED", "CANCELLED"})
MAX_FIELD_LENGTHS: dict[str, int] = {
    "order_id": 50,
    "customer_id": 50,
    "product_id": 50,
    "category": 50,
    "channel": 30,
    "region": 50,
}

SILVER_ARROW_SCHEMA = pa.schema(
    [
        pa.field("order_id", pa.string(), nullable=False),
        pa.field("order_date", pa.date32(), nullable=False),
        pa.field("order_year", pa.int32(), nullable=False),
        pa.field("order_month", pa.int32(), nullable=False),
        pa.field("customer_id", pa.string(), nullable=False),
        pa.field("customer_email_hash", pa.string(), nullable=False),
        pa.field("product_id", pa.string(), nullable=False),
        pa.field("category", pa.string(), nullable=False),
        pa.field("channel", pa.string(), nullable=False),
        pa.field("region", pa.string(), nullable=False),
        pa.field("quantity", pa.int64(), nullable=False),
        pa.field("unit_price", pa.float64(), nullable=False),
        pa.field("discount_pct", pa.float64(), nullable=False),
        pa.field("gross_amount", pa.float64(), nullable=False),
        pa.field("net_amount", pa.float64(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("_source_file", pa.string(), nullable=False),
        pa.field("_ingested_at", pa.string(), nullable=False),
        pa.field("_processed_at", pa.string(), nullable=False),
    ]
)


@dataclass(frozen=True)
class SilverResult:
    table_path: Path
    rows_read: int
    rows_valid: int
    rows_quarantined: int
    duplicates_removed: int
    delta_version: int
    quarantine_path: Path | None


def _clean_text(series: pd.Series) -> pd.Series:
    cleaned = series.astype("string").str.strip()
    return cleaned.mask(cleaned.str.lower().isin(NULL_SENTINELS), pd.NA)


def _save_quarantine(quarantine_df: pd.DataFrame, quarantine_dir: Path, run_id: str) -> Path | None:
    if quarantine_df.empty:
        return None
    if not re.match(r"^[A-Za-z0-9_-]{1,64}$", run_id):
        raise ValueError(f"run_id inválido o inseguro (CWE-22): '{run_id}'")
    root = quarantine_dir.resolve()
    root.mkdir(parents=True, exist_ok=True)
    out_path = (root / f"silver_quarantine_{run_id}.csv").resolve()
    if not out_path.is_relative_to(root):
        raise ValueError(f"Ruta de cuarentena fuera de directorio permitido: '{run_id}'")
    safe_df = quarantine_df.drop_duplicates().copy()
    for col in safe_df.columns:
        safe_df[col] = safe_df[col].map(sanitize_csv_value)
    safe_df.to_csv(out_path, index=False)
    logger.warning("Registros Silver en cuarentena (%d): %s", len(quarantine_df), out_path)
    return out_path


def process_silver_merge(
    config: LakehouseConfig,
    run_id: str,
    batch_id: str | None = None,
) -> SilverResult:
    """Transforma datos Bronze, aplica reglas de calidad y ejecuta Delta ACID MERGE en Silver."""
    bronze_path = safe_table_path(
        config.lakehouse_root_dir,
        config.unity_catalog.bronze_schema,
        "orders_raw",
    )
    silver_path = safe_table_path(
        config.lakehouse_root_dir,
        config.unity_catalog.silver_schema,
        "orders",
    )

    bronze_dt = DeltaTable(str(bronze_path))
    raw_df = bronze_dt.to_pandas(engine="datafusion")
    if batch_id is not None:
        raw_df = raw_df.loc[raw_df["_batch_id"] == batch_id].copy()

    rows_read = len(raw_df)
    if rows_read == 0:
        version = DeltaTable(str(silver_path)).version() if (silver_path / "_delta_log").exists() else -1
        return SilverResult(silver_path, 0, 0, 0, 0, version, None)

    df = raw_df.copy()
    for col in ("order_id", "customer_id", "customer_email", "product_id", "category", "channel", "region", "status"):
        df[col] = _clean_text(df[col])

    df["order_id"] = df["order_id"].str.upper()
    df["customer_id"] = df["customer_id"].str.upper()
    df["product_id"] = df["product_id"].str.upper()
    df["category"] = df["category"].str.lower()
    df["channel"] = df["channel"].str.lower()
    df["status"] = df["status"].str.upper()

    parsed_date = pd.to_datetime(df["order_date"].astype("string").str.strip(), format="%Y-%m-%d", errors="coerce")
    qty = pd.to_numeric(df["quantity"], errors="coerce")
    price = pd.to_numeric(df["unit_price"], errors="coerce")
    disc = pd.to_numeric(_clean_text(df["discount_pct"]).fillna("0"), errors="coerce")

    reasons = pd.Series([""] * len(df), index=df.index, dtype="object")

    def _add(mask: pd.Series, msg: str) -> None:
        nonlocal reasons
        if mask.any():
            reasons = reasons.where(~mask, reasons.where(reasons == "", reasons + "; ") + msg)

    for col in ("order_id", "customer_id", "customer_email", "product_id", "category", "channel", "region", "status"):
        _add(df[col].isna(), f"missing_{col}")
    _add(
        df["customer_email"].notna() & ~df["customer_email"].str.contains("@", regex=False, na=False),
        "invalid_customer_email",
    )
    for col, max_len in MAX_FIELD_LENGTHS.items():
        _add(df[col].str.len().fillna(0) > max_len, f"too_long_{col}")

    _add(parsed_date.isna(), "invalid_order_date")
    _add(qty.isna() | ~np.isfinite(qty) | (qty <= 0) | (qty % 1 != 0), "invalid_quantity")
    _add(price.isna() | ~np.isfinite(price) | (price <= 0), "invalid_unit_price")
    _add(disc.isna() | ~np.isfinite(disc) | (disc < 0) | (disc > 100), "invalid_discount_pct")
    _add(df["status"].notna() & ~df["status"].isin(VALID_STATUSES), "invalid_status")

    invalid_mask = reasons != ""
    quarantine_df = raw_df.loc[invalid_mask].copy()
    # Nunca escribir emails PII en claro en cuarentena si existieran: enmascarar al exportar
    if "customer_email" in quarantine_df.columns:
        quarantine_df["customer_email"] = quarantine_df["customer_email"].map(
            lambda v: hash_pii_email(str(v))[:12] + "..." if pd.notna(v) and str(v).strip() else v
        )
    quarantine_df["rejection_reason"] = reasons.loc[invalid_mask].values
    quarantine_df = quarantine_df.drop_duplicates().reset_index(drop=True)
    quarantine_path = _save_quarantine(quarantine_df, config.quarantine_dir, run_id)

    valid_df = df.loc[~invalid_mask].copy()
    duplicates_removed = 0

    if not valid_df.empty:
        valid_df["order_date"] = parsed_date.loc[~invalid_mask].dt.date
        valid_df["order_year"] = parsed_date.loc[~invalid_mask].dt.year.astype("int32")
        valid_df["order_month"] = parsed_date.loc[~invalid_mask].dt.month.astype("int32")
        valid_df["customer_email_hash"] = valid_df["customer_email"].map(hash_pii_email)
        valid_df["quantity"] = qty.loc[~invalid_mask].astype("int64")
        valid_df["unit_price"] = price.loc[~invalid_mask].round(2).astype("float64")
        valid_df["discount_pct"] = disc.loc[~invalid_mask].round(2).astype("float64")
        valid_df["gross_amount"] = (valid_df["quantity"] * valid_df["unit_price"]).round(2)
        valid_df["net_amount"] = (
            valid_df["gross_amount"] * (1.0 - valid_df["discount_pct"] / 100.0)
        ).round(2)
        valid_df["_processed_at"] = datetime.now(timezone.utc).isoformat()
        valid_df["_ingested_at"] = (
            pd.to_datetime(valid_df["_ingested_at"], format="ISO8601", utc=True)
            .dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        )

        # Deduplicación determinista: prevalece el evento más reciente (order_date, _ingested_at) con desempate estable
        valid_df = valid_df.sort_values(
            ["order_date", "_ingested_at", "_source_file", "_batch_id", "status", "quantity", "unit_price"],
            kind="stable",
        )
        before_dedup = len(valid_df)
        valid_df = valid_df.drop_duplicates(subset=["order_id"], keep="last").reset_index(drop=True)
        duplicates_removed = before_dedup - len(valid_df)

        cols = [f.name for f in SILVER_ARROW_SCHEMA]
        arrow_table = pa.Table.from_pandas(valid_df[cols], schema=SILVER_ARROW_SCHEMA, preserve_index=False)

        silver_path.parent.mkdir(parents=True, exist_ok=True)
        if not (silver_path / "_delta_log").exists():
            write_deltalake(
                str(silver_path),
                arrow_table,
                mode="overwrite",
                partition_by=["order_year", "order_month"],
            )
        else:
            target_dt = DeltaTable(str(silver_path))
            (
                target_dt.merge(
                    source=arrow_table,
                    predicate="t.order_id = s.order_id",
                    source_alias="s",
                    target_alias="t",
                )
                .when_matched_update_all(
                    predicate=(
                        "s.order_date > t.order_date "
                        "OR (s.order_date = t.order_date AND s._ingested_at >= t._ingested_at)"
                    )
                )
                .when_not_matched_insert_all()
                .execute()
            )
    elif not (silver_path / "_delta_log").exists():
        # Garantiza tabla Delta Silver vacía con esquema válido si el primer lote fue 100% inválido
        silver_path.parent.mkdir(parents=True, exist_ok=True)
        empty_arrow = pa.Table.from_pylist([], schema=SILVER_ARROW_SCHEMA)
        write_deltalake(
            str(silver_path),
            empty_arrow,
            mode="overwrite",
            partition_by=["order_year", "order_month"],
        )

    version = DeltaTable(str(silver_path)).version() if (silver_path / "_delta_log").exists() else -1
    logger.info(
        "Silver Delta ACID MERGE completado | leídas=%d | válidas=%d | cuarentena=%d | duplicados=%d | delta_version=%d",
        rows_read,
        len(valid_df),
        len(quarantine_df),
        duplicates_removed,
        version,
    )
    return SilverResult(
        table_path=silver_path,
        rows_read=rows_read,
        rows_valid=len(valid_df),
        rows_quarantined=len(quarantine_df),
        duplicates_removed=duplicates_removed,
        delta_version=version,
        quarantine_path=quarantine_path,
    )
