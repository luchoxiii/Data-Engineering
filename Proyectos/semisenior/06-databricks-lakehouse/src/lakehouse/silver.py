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

from lakehouse.bronze import CANONICAL_HASH_COLUMNS, OPTIONAL_VERSION_COLUMNS, compute_record_sha256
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
        pa.field("_business_ts", pa.string(), nullable=False),
        pa.field("_source_version", pa.int64(), nullable=False),
        pa.field("_record_sha256", pa.string(), nullable=False),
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


def _parse_optional_utc_ts(raw_val: object) -> str | None:
    """Normaliza timestamp ISO-8601 a UTC (`%Y-%m-%dT%H:%M:%S.%fZ`); '' si ausente, None si inválido."""
    if pd.isna(raw_val):
        return ""
    text = str(raw_val).strip()
    if text.lower() in NULL_SENTINELS:
        return ""
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _parse_optional_source_version(raw_val: object) -> int | None:
    """Parsea `source_version` entero no negativo; 0 si ausente, None si inválido."""
    if pd.isna(raw_val):
        return 0
    if isinstance(raw_val, bool):
        return None
    text = str(raw_val).strip()
    if text.lower() in NULL_SENTINELS:
        return 0
    if not re.fullmatch(r"\d+", text):
        return None
    val = int(text)
    if val > (2**63 - 1):
        return None
    return val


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
    for opt_col in OPTIONAL_VERSION_COLUMNS:
        if opt_col not in df.columns:
            df[opt_col] = pd.NA

    for col in ("order_id", "customer_id", "customer_email", "product_id", "category", "channel", "region", "status"):
        df[col] = _clean_text(df[col])

    df["order_id"] = df["order_id"].str.upper()
    df["customer_id"] = df["customer_id"].str.upper()
    df["product_id"] = df["product_id"].str.upper()
    df["category"] = df["category"].str.lower()
    df["channel"] = df["channel"].str.lower()
    df["status"] = df["status"].str.upper()

    parsed_date = pd.to_datetime(df["order_date"].astype("string").str.strip(), format="%Y-%m-%d", errors="coerce")
    parsed_event_ts = df["event_ts"].map(_parse_optional_utc_ts)
    parsed_updated_at = df["updated_at"].map(_parse_optional_utc_ts)
    parsed_source_ver = df["source_version"].map(_parse_optional_source_version)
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
    _add(parsed_event_ts.isna(), "invalid_event_ts")
    _add(parsed_updated_at.isna(), "invalid_updated_at")
    _add(parsed_source_ver.isna(), "invalid_source_version")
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
        valid_dates = parsed_date.loc[~invalid_mask]
        valid_df["order_date"] = valid_dates.dt.date
        valid_df["order_year"] = valid_dates.dt.year.astype("int32")
        valid_df["order_month"] = valid_dates.dt.month.astype("int32")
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

        # Precedencia estricta por versión de negocio:
        # 1) updated_at / event_ts UTC (fallback order_date a 00:00:00Z si no vienen)
        # 2) source_version explícita (0 si ausente)
        # 3) _source_file (orden determinista de lotes)
        # 4) _record_sha256 (hash canónico del contenido)
        # Nunca se usa _ingested_at para desempatar: un re-procesamiento tardío jamás puede
        # sobrescribir una versión de negocio más reciente.
        date_fallback_ts = valid_dates.dt.strftime("%Y-%m-%dT00:00:00.000000Z")
        upd_ts_valid = parsed_updated_at.loc[~invalid_mask]
        evt_ts_valid = parsed_event_ts.loc[~invalid_mask]
        business_ts: list[str] = []
        for u_ts, e_ts, d_ts in zip(upd_ts_valid, evt_ts_valid, date_fallback_ts):
            if u_ts:
                business_ts.append(str(u_ts))
            elif e_ts:
                business_ts.append(str(e_ts))
            else:
                business_ts.append(str(d_ts))
        valid_df["_business_ts"] = business_ts
        valid_df["_source_version"] = parsed_source_ver.loc[~invalid_mask].astype("int64")

        if "_record_sha256" in valid_df.columns and valid_df["_record_sha256"].notna().all():
            valid_df["_record_sha256"] = valid_df["_record_sha256"].astype(str)
        else:
            raw_valid = raw_df.loc[~invalid_mask].copy()
            for opt_col in OPTIONAL_VERSION_COLUMNS:
                if opt_col not in raw_valid.columns:
                    raw_valid[opt_col] = None
            valid_df["_record_sha256"] = [
                compute_record_sha256(vals)
                for vals in raw_valid[list(CANONICAL_HASH_COLUMNS)].itertuples(index=False, name=None)
            ]

        valid_df = valid_df.sort_values(
            ["_business_ts", "_source_version", "_source_file", "_record_sha256"],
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
                        "s._business_ts > t._business_ts "
                        "OR (s._business_ts = t._business_ts AND s._source_version > t._source_version) "
                        "OR (s._business_ts = t._business_ts AND s._source_version = t._source_version "
                        "    AND s._source_file > t._source_file) "
                        "OR (s._business_ts = t._business_ts AND s._source_version = t._source_version "
                        "    AND s._source_file = t._source_file AND s._record_sha256 > t._record_sha256)"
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
