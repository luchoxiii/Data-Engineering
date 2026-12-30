"""Motor local distribuido y benchmark comparativo (No Optimizado vs Optimizado) sin JVM."""

from __future__ import annotations

import csv
import json
import math
import time
import tracemalloc
import uuid
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

try:
    import polars as _pl
except ImportError:  # pragma: no cover - fallback a Pandas/NumPy
    _pl = None

try:
    from portfolio_fast_core import (
        hash_pii_batch as _hash_pii_batch_rs,
        sanitize_csv_batch as _sanitize_csv_batch_rs,
    )
except ImportError:  # pragma: no cover - fallback a Python puro
    _hash_pii_batch_rs = None
    _sanitize_csv_batch_rs = None

from .config import SparkPipelineConfig
from .data_generator import GeneratedDatasetPaths, generate_multi_format_dataset
from .logger import get_logger
from .parquet_io import (
    ParquetDatasetSummary,
    write_hive_partitioned_parquet,
    write_quarantine_parquet,
)
from .security import check_file_size, safe_subpath, sanitize_csv_value, validate_run_id
from .skew_analysis import SkewComparisonReport, evaluate_skew_and_salting

import hashlib

logger = get_logger(__name__)

VALID_CHANNELS = frozenset({"web", "mobile", "marketplace", "store"})
VALID_STATUSES = frozenset({"completed", "cancelled"})
_PRICE_QUANTUM = Decimal("0.01")
_ZERO_MONEY = Decimal("0.00")


def _quantize_positive_price(raw_val: Any) -> Decimal | None:
    """Cuantiza un precio monetario con Decimal (ROUND_HALF_UP, 0.01) y valida > 0.00 DESPUÉS de redondear."""
    if raw_val is None or isinstance(raw_val, bool):
        return None
    text = str(raw_val).strip()
    if not text or "_" in text:
        return None
    try:
        dec = Decimal(text)
    except InvalidOperation:
        return None
    if not dec.is_finite():
        return None
    quantized = dec.quantize(_PRICE_QUANTUM, rounding=ROUND_HALF_UP)
    if quantized <= _ZERO_MONEY:
        return None
    return quantized

OUTPUT_PARQUET_SCHEMA = pa.schema(
    [
        ("order_id", pa.string()),
        ("order_date", pa.string()),
        ("customer_id_sha256", pa.string()),
        ("product_id", pa.string()),
        ("category", pa.string()),
        ("store_id", pa.string()),
        ("region", pa.string()),
        ("channel", pa.string()),
        ("quantity", pa.int64()),
        ("net_amount", pa.float64()),
        ("gross_margin", pa.float64()),
        ("avg_event_latency_ms", pa.float64()),
        ("region_7d_rolling_revenue", pa.float64()),
        ("category_product_rank", pa.int64()),
        ("_run_id", pa.string()),
        ("_data_classification", pa.string()),
    ]
)


@dataclass(frozen=True)
class StrategyBenchmark:
    strategy_name: str
    duration_ms: float
    peak_mem_kb: float
    rows_processed: int
    throughput_rps: float
    total_completed_revenue: float
    total_completed_margin: float


@dataclass(frozen=True)
class DistributedBenchmarkReport:
    run_id: str
    engine: str
    input_orders_rows: int
    valid_orders_rows: int
    quarantined_rows: int
    duplicates_removed: int
    web_events_rows: int
    input_total_bytes: int
    output_parquet_bytes: int
    compression_ratio: float
    parquet_partitions_written: int
    unoptimized: StrategyBenchmark
    optimized: StrategyBenchmark
    speedup_factor: float
    equivalence_ok: bool
    skew_report: SkewComparisonReport
    parquet_summary: ParquetDatasetSummary | None = None


def _save_quarantine(df: pd.DataFrame, quarantine_dir: Path, run_id: str) -> Path:
    safe_id = validate_run_id(run_id)
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = (quarantine_dir / f"spark_quarantine_{safe_id}.csv").resolve()
    if not out_path.is_relative_to(quarantine_dir.resolve()):
        raise ValueError("Path Traversal detectado en ruta de cuarentena.")

    dedup_df = df.drop_duplicates().reset_index(drop=True)
    fieldnames = list(dedup_df.columns)
    if _sanitize_csv_batch_rs is not None and not dedup_df.empty:
        safe_cols: dict[str, list[str]] = {}
        for col in fieldnames:
            raw_vals = ["" if pd.isna(v) else str(v) for v in dedup_df[col].tolist()]
            safe_cols[col] = _sanitize_csv_batch_rs(raw_vals)
        with out_path.open("w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(fieldnames)
            writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
        return out_path

    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for rec in dedup_df.to_dict("records"):
            writer.writerow({k: sanitize_csv_value("" if pd.isna(v) else str(v)) for k, v in rec.items()})
    return out_path


def _clean_orders_csv(
    orders_csv: Path, max_mb: int
) -> tuple[pd.DataFrame, pd.DataFrame, int, int]:
    check_file_size(orders_csv, max_mb)
    with orders_csv.open("r", encoding="utf-8-sig", newline="") as fh:
        raw_header = next(csv.reader(fh), None)
    if not raw_header:
        raise ValueError(f"Archivo CSV vacío sin encabezados: {orders_csv.name}")
    normalized_hdr = [c.strip().lower() for c in raw_header]
    seen_hdr: set[str] = set()
    dup_hdr = sorted({c for c in normalized_hdr if c in seen_hdr or seen_hdr.add(c)})
    if dup_hdr:
        raise ValueError(f"Columnas CSV duplicadas en '{orders_csv.name}': {dup_hdr}")
    required = {
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "store_id",
        "channel",
        "status",
        "quantity",
        "unit_price",
        "discount_pct",
    }
    missing = sorted(required - set(normalized_hdr))
    if missing:
        raise ValueError(f"Columnas faltantes en orders.csv: {missing}")

    if _pl is not None:
        raw_pl = _pl.read_csv(
            orders_csv,
            infer_schema_length=0,
            null_values=[],
        ).fill_null("")
        raw_pl = raw_pl.rename(dict(zip(raw_pl.columns, normalized_hdr)))

        rows_read = raw_pl.height
        qty_f = _pl.col("quantity").str.strip_chars().cast(_pl.Float64, strict=False)
        quantized_prices: list[float | None] = [
            float(q) if (q := _quantize_positive_price(v)) is not None else None
            for v in raw_pl["unit_price"].to_list()
        ]
        raw_pl = raw_pl.with_columns(
            _pl.Series("_unit_price_quantized", quantized_prices, dtype=_pl.Float64)
        )
        price_q = _pl.col("_unit_price_quantized")
        disc_f = (
            _pl.when(_pl.col("discount_pct").str.strip_chars() == "")
            .then(_pl.lit("0.0"))
            .otherwise(_pl.col("discount_pct").str.strip_chars())
            .cast(_pl.Float64, strict=False)
        )
        parsed_dt = _pl.col("order_date").str.strip_chars().str.to_date("%Y-%m-%d", strict=False)
        chan_c = _pl.col("channel").str.strip_chars().str.to_lowercase()
        stat_c = _pl.col("status").str.strip_chars().str.to_lowercase()

        valid_expr = (
            (_pl.col("order_id").str.strip_chars() != "")
            & parsed_dt.is_not_null()
            & qty_f.is_not_null()
            & qty_f.is_finite()
            & (qty_f > 0)
            & ((qty_f % 1.0) == 0.0)
            & price_q.is_not_null()
            & price_q.is_finite()
            & (price_q > 0)
            & disc_f.is_not_null()
            & disc_f.is_finite()
            & (disc_f >= 0.0)
            & (disc_f <= 100.0)
            & chan_c.is_in(list(VALID_CHANNELS))
            & stat_c.is_in(list(VALID_STATUSES))
        )

        flagged = raw_pl.with_columns(valid_expr.alias("_is_valid"))
        bad_pl = flagged.filter(~_pl.col("_is_valid")).drop(["_is_valid", "_unit_price_quantized"])
        quarantine_df = bad_pl.to_pandas()
        if not quarantine_df.empty:
            q_reasons: list[str] = []
            for rec in quarantine_df.to_dict("records"):
                def _s(key: str) -> str:
                    val = rec.get(key)
                    return "" if val is None or (isinstance(val, float) and math.isnan(val)) else str(val).strip()

                r: list[str] = []
                if not _s("order_id"):
                    r.append("missing_order_id")
                if pd.isna(pd.to_datetime(_s("order_date"), format="%Y-%m-%d", errors="coerce")):
                    r.append("invalid_order_date")
                try:
                    qv = float(_s("quantity"))
                    if not math.isfinite(qv) or qv <= 0 or qv % 1 != 0:
                        r.append("invalid_quantity")
                except ValueError:
                    r.append("invalid_quantity")
                if _quantize_positive_price(_s("unit_price")) is None:
                    r.append("invalid_unit_price")
                try:
                    dv_raw = _s("discount_pct")
                    dv = 0.0 if dv_raw == "" else float(dv_raw)
                    if not math.isfinite(dv) or dv < 0.0 or dv > 100.0:
                        r.append("invalid_discount_pct")
                except ValueError:
                    r.append("invalid_discount_pct")
                if _s("channel").lower() not in VALID_CHANNELS:
                    r.append("invalid_channel")
                if _s("status").lower() not in VALID_STATUSES:
                    r.append("invalid_status")
                q_reasons.append("; ".join(r) or "failed_spark_quality_gate")
            quarantine_df["rejection_reason"] = q_reasons

        clean_pl = (
            flagged.filter(_pl.col("_is_valid"))
            .with_columns(
                _pl.col("order_id").str.strip_chars().str.to_uppercase(),
                _pl.col("order_date").str.strip_chars(),
                _pl.col("customer_id").str.strip_chars().str.to_uppercase(),
                _pl.col("product_id").str.strip_chars().str.to_uppercase(),
                _pl.col("store_id").str.strip_chars().str.to_uppercase(),
                chan_c.alias("channel"),
                stat_c.alias("status"),
                qty_f.cast(_pl.Int64).alias("quantity"),
                price_q.alias("unit_price"),
                disc_f.round(2).alias("discount_pct"),
            )
            .drop(["_is_valid", "_unit_price_quantized"])
        )
        before_dedup = clean_pl.height
        clean_pl = clean_pl.unique(subset=["order_id"], keep="last", maintain_order=True)
        duplicates_removed = before_dedup - clean_pl.height
        return clean_pl.to_pandas(), quarantine_df, rows_read, duplicates_removed

    raw = pd.read_csv(orders_csv, dtype=str, encoding="utf-8-sig", keep_default_na=False)
    raw.columns = normalized_hdr

    rows_read = len(raw)
    df = raw.copy()
    parsed_date = pd.to_datetime(df["order_date"].str.strip(), format="%Y-%m-%d", errors="coerce")
    qty = pd.to_numeric(df["quantity"], errors="coerce")
    price_dec = df["unit_price"].map(_quantize_positive_price)
    price = pd.Series(
        [float(q) if q is not None else np.nan for q in price_dec],
        index=df.index,
        dtype="float64",
    )
    disc = pd.to_numeric(df["discount_pct"].replace("", "0.0"), errors="coerce")
    chan = df["channel"].str.strip().str.lower()
    stat = df["status"].str.strip().str.lower()

    valid_mask = (
        (df["order_id"].str.strip() != "")
        & parsed_date.notna()
        & qty.notna()
        & np.isfinite(qty)
        & (qty > 0)
        & (qty % 1 == 0)
        & price.notna()
        & np.isfinite(price)
        & (price > 0)
        & disc.notna()
        & np.isfinite(disc)
        & (disc >= 0.0)
        & (disc <= 100.0)
        & chan.isin(VALID_CHANNELS)
        & stat.isin(VALID_STATUSES)
    )

    quarantine_df = raw.loc[~valid_mask].copy()
    if not quarantine_df.empty:
        q_idx = quarantine_df.index
        q_reasons: list[str] = []
        for idx in q_idx:
            r: list[str] = []
            if df.at[idx, "order_id"].strip() == "":
                r.append("missing_order_id")
            if pd.isna(parsed_date.at[idx]):
                r.append("invalid_order_date")
            q_v = qty.at[idx]
            if pd.isna(q_v) or not np.isfinite(q_v) or q_v <= 0 or q_v % 1 != 0:
                r.append("invalid_quantity")
            p_v = price.at[idx]
            if pd.isna(p_v) or not np.isfinite(p_v) or p_v <= 0:
                r.append("invalid_unit_price")
            d_v = disc.at[idx]
            if pd.isna(d_v) or not np.isfinite(d_v) or d_v < 0.0 or d_v > 100.0:
                r.append("invalid_discount_pct")
            if chan.at[idx] not in VALID_CHANNELS:
                r.append("invalid_channel")
            if stat.at[idx] not in VALID_STATUSES:
                r.append("invalid_status")
            q_reasons.append("; ".join(r) or "failed_spark_quality_gate")
        quarantine_df["rejection_reason"] = q_reasons

    clean = df.loc[valid_mask].copy()
    clean["order_id"] = clean["order_id"].str.strip().str.upper()
    clean["customer_id"] = clean["customer_id"].str.strip().str.upper()
    clean["product_id"] = clean["product_id"].str.strip().str.upper()
    clean["store_id"] = clean["store_id"].str.strip().str.upper()
    clean["channel"] = chan.loc[valid_mask].values
    clean["status"] = stat.loc[valid_mask].values
    clean["quantity"] = qty.loc[valid_mask].astype("int64").values
    clean["unit_price"] = price.loc[valid_mask].astype("float64").values
    clean["discount_pct"] = disc.loc[valid_mask].astype("float64").round(2).values

    before_dedup = len(clean)
    clean = clean.drop_duplicates(subset=["order_id"], keep="last").reset_index(drop=True)
    duplicates_removed = before_dedup - len(clean)
    return clean, quarantine_df, rows_read, duplicates_removed


def _read_web_events_jsonl(jsonl_path: Path, max_mb: int) -> pd.DataFrame:
    check_file_size(jsonl_path, max_mb)
    if _pl is not None:
        try:
            ev_pl = _pl.read_ndjson(
                jsonl_path,
                schema={
                    "order_id": _pl.String,
                    "event_type": _pl.String,
                    "latency_ms": _pl.Float64,
                    "device": _pl.String,
                },
            )
            ev_pl = (
                ev_pl.filter(_pl.col("latency_ms").is_not_null() & _pl.col("latency_ms").is_finite())
                .with_columns(_pl.col("order_id").str.strip_chars().str.to_uppercase())
            )
            return ev_pl.to_pandas()
        except (OSError, ValueError, RuntimeError) as exc:
            # Fallback al parser estricto línea por línea para reportar CWE-674 / JSON inválido
            logger.debug("Polars read_ndjson fallback a parser estricto: %s", type(exc).__name__)
    records: list[dict[str, Any]] = []
    with jsonl_path.open("r", encoding="utf-8") as fh:
        for line in fh:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                item = json.loads(stripped)
            except (json.JSONDecodeError, RecursionError) as exc:
                raise ValueError(f"Línea JSONL inválida o demasiado profunda (CWE-674): {type(exc).__name__}") from exc
            if not isinstance(item, dict):
                continue
            lat = item.get("latency_ms")
            raw_oid = item.get("order_id")
            raw_evt = item.get("event_type")
            raw_dev = item.get("device")
            if not isinstance(lat, bool) and isinstance(lat, (int, float)) and math.isfinite(float(lat)):
                records.append(
                    {
                        "order_id": "" if raw_oid is None else str(raw_oid).strip().upper(),
                        "event_type": "" if raw_evt is None else str(raw_evt),
                        "latency_ms": float(lat),
                        "device": "" if raw_dev is None else str(raw_dev),
                    }
                )
    return pd.DataFrame(records)


def _compute_analytics_unoptimized(
    clean_orders: pd.DataFrame,
    web_events: pd.DataFrame,
    products_parquet: Path,
    stores_parquet: Path,
) -> tuple[pd.DataFrame, StrategyBenchmark]:
    """Ruta NO optimizada: lee todas las columnas, filtra tarde tras joins amplios y usa apply fila-a-fila."""
    tracemalloc.start()
    t0 = time.perf_counter()

    # Sin column pruning (lee dimensiones completas) ni pre-agregación previa al join
    products_df = pd.read_parquet(products_parquet)
    stores_df = pd.read_parquet(stores_parquet)

    joined = (
        clean_orders.merge(products_df, on="product_id", how="inner")
        .merge(stores_df, on="store_id", how="inner")
        .merge(web_events, on="order_id", how="left")
    )

    # Filtro tardío (predicate pushdown ausente)
    completed = joined.loc[joined["status"] == "completed"].copy()

    # Cálculo fila-a-fila lento (simula UDF Python sin vectorizar) con igual regla de redondeo
    completed["net_amount"] = completed.apply(
        lambda r: float(
            np.round(
                np.round(r["quantity"] * r["unit_price"], 2)
                - np.round(np.round(r["quantity"] * r["unit_price"], 2) * (r["discount_pct"] / 100.0), 2),
                2,
            )
        ),
        axis=1,
    )
    completed["gross_margin"] = completed.apply(
        lambda r: float(np.round(r["net_amount"] - np.round(r["quantity"] * r["unit_cost"], 2), 2)),
        axis=1,
    )

    # Agrupación tardía por order_id tras join 1:N con web_events
    dedup = (
        completed.groupby(
            ["order_id", "order_date", "customer_id", "product_id", "category", "store_id", "region", "channel"],
            as_index=False,
        )
        .agg(
            quantity=("quantity", "first"),
            net_amount=("net_amount", "first"),
            gross_margin=("gross_margin", "first"),
            avg_event_latency_ms=("latency_ms", "mean"),
        )
    )
    dedup["avg_event_latency_ms"] = (
        pd.to_numeric(dedup["avg_event_latency_ms"], errors="coerce").fillna(0.0).round(2)
    )

    # Ventana 1: Rolling 7 días calendario reales de ingresos por región
    daily_reg = (
        dedup.groupby(["region", "order_date"], as_index=False)["net_amount"]
        .sum()
    )
    daily_reg["_dt"] = pd.to_datetime(daily_reg["order_date"], format="%Y-%m-%d")
    daily_reg = daily_reg.sort_values(["region", "_dt"])
    rolling_7d = (
        daily_reg.set_index("_dt")
        .groupby("region", sort=False)["net_amount"]
        .rolling("7D", min_periods=1)
        .sum()
        .round(2)
        .reset_index()
        .rename(columns={"net_amount": "region_7d_rolling_revenue"})
    )
    rolling_7d["order_date"] = rolling_7d["_dt"].dt.strftime("%Y-%m-%d")
    dedup = dedup.merge(
        rolling_7d[["region", "order_date", "region_7d_rolling_revenue"]],
        on=["region", "order_date"],
        how="left",
    )

    # Ventana 2: Ranking de productos por categoría según ingresos
    prod_cat = dedup.groupby(["category", "product_id"], as_index=False)["net_amount"].sum()
    prod_cat["category_product_rank"] = (
        prod_cat.groupby("category")["net_amount"].rank(method="dense", ascending=False).astype("int64")
    )
    dedup = dedup.merge(prod_cat[["category", "product_id", "category_product_rank"]], on=["category", "product_id"], how="left")

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    rev = round(float(dedup["net_amount"].sum()), 2)
    margin = round(float(dedup["gross_margin"].sum()), 2)
    rps = round(len(clean_orders) / (elapsed_ms / 1000.0), 1) if elapsed_ms > 0 else 0.0
    return dedup, StrategyBenchmark(
        strategy_name="unoptimized_late_filter_wide_join",
        duration_ms=elapsed_ms,
        peak_mem_kb=round(peak / 1024.0, 1),
        rows_processed=len(clean_orders),
        throughput_rps=rps,
        total_completed_revenue=rev,
        total_completed_margin=margin,
    )


def _compute_analytics_optimized_polars(
    clean_orders: pd.DataFrame,
    web_events: pd.DataFrame,
    products_parquet: Path,
    stores_parquet: Path,
) -> tuple[pd.DataFrame, StrategyBenchmark]:
    """Ruta OPTIMIZADA con Polars (motor columnar Rust multi-hilo + predicate/projection pushdown)."""
    if _pl is None:
        raise RuntimeError("Polars no está instalado en el entorno.")
    tracemalloc.start()
    t0 = time.perf_counter()

    needed_cols = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "store_id",
        "channel",
        "quantity",
        "unit_price",
        "discount_pct",
    ]
    orders_lf = (
        _pl.from_pandas(clean_orders[["status", *needed_cols]])
        .lazy()
        .filter(_pl.col("status") == "completed")
        .select(needed_cols)
    )

    products_lf = _pl.scan_parquet(products_parquet).select(["product_id", "category", "unit_cost"])
    stores_lf = _pl.scan_parquet(stores_parquet).select(["store_id", "region"])

    joined_lf = (
        orders_lf.join(products_lf, on="product_id", how="inner")
        .join(stores_lf, on="store_id", how="inner")
    )

    if not web_events.empty:
        ev_lf = (
            _pl.from_pandas(web_events[["order_id", "latency_ms"]])
            .lazy()
            .group_by("order_id")
            .agg(_pl.col("latency_ms").mean().round(2, mode="half_to_even").alias("avg_event_latency_ms"))
        )
        joined_lf = joined_lf.join(ev_lf, on="order_id", how="left").with_columns(
            _pl.col("avg_event_latency_ms").fill_null(0.0)
        )
    else:
        joined_lf = joined_lf.with_columns(_pl.lit(0.0).alias("avg_event_latency_ms"))

    gross_expr = (_pl.col("quantity").cast(_pl.Float64) * _pl.col("unit_price")).round(2, mode="half_to_even")
    disc_expr = (gross_expr * (_pl.col("discount_pct") / 100.0)).round(2, mode="half_to_even")
    net_expr = (gross_expr - disc_expr).round(2, mode="half_to_even")
    cogs_expr = (_pl.col("quantity").cast(_pl.Float64) * _pl.col("unit_cost")).round(2, mode="half_to_even")

    base_df = joined_lf.with_columns(
        net_expr.alias("net_amount"),
        (net_expr - cogs_expr).round(2, mode="half_to_even").alias("gross_margin"),
    ).collect()

    daily_reg = (
        base_df.group_by(["region", "order_date"])
        .agg(_pl.col("net_amount").sum().alias("daily_rev"))
        .with_columns(_pl.col("order_date").str.to_date("%Y-%m-%d").alias("_dt"))
        .sort(["region", "_dt"])
        .with_columns(
            _pl.col("daily_rev")
            .rolling_sum_by("_dt", window_size="7d")
            .over("region")
            .round(2, mode="half_to_even")
            .alias("region_7d_rolling_revenue")
        )
        .select(["region", "order_date", "region_7d_rolling_revenue"])
    )

    prod_cat = (
        base_df.group_by(["category", "product_id"])
        .agg(_pl.col("net_amount").sum().alias("prod_rev"))
        .with_columns(
            _pl.col("prod_rev")
            .rank(method="dense", descending=True)
            .over("category")
            .cast(_pl.Int64)
            .alias("category_product_rank")
        )
        .select(["category", "product_id", "category_product_rank"])
    )

    out_cols = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "category",
        "store_id",
        "region",
        "channel",
        "quantity",
        "net_amount",
        "gross_margin",
        "avg_event_latency_ms",
        "region_7d_rolling_revenue",
        "category_product_rank",
    ]
    final_pl = (
        base_df.join(daily_reg, on=["region", "order_date"], how="left")
        .join(prod_cat, on=["category", "product_id"], how="left")
        .select(out_cols)
    )
    result = final_pl.to_pandas()

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    rev = round(float(final_pl["net_amount"].sum()), 2)
    margin = round(float(final_pl["gross_margin"].sum()), 2)
    rps = round(len(clean_orders) / (elapsed_ms / 1000.0), 1) if elapsed_ms > 0 else 0.0
    return result, StrategyBenchmark(
        strategy_name="optimized_polars_rust_pushdown_vectorized",
        duration_ms=elapsed_ms,
        peak_mem_kb=round(peak / 1024.0, 1),
        rows_processed=len(clean_orders),
        throughput_rps=rps,
        total_completed_revenue=rev,
        total_completed_margin=margin,
    )


def _compute_analytics_optimized(
    clean_orders: pd.DataFrame,
    web_events: pd.DataFrame,
    products_parquet: Path,
    stores_parquet: Path,
) -> tuple[pd.DataFrame, StrategyBenchmark]:
    """Ruta OPTIMIZADA: Polars (Rust columnar) si está disponible; fallback Pandas/NumPy vectorizado."""
    if _pl is not None:
        return _compute_analytics_optimized_polars(
            clean_orders, web_events, products_parquet, stores_parquet
        )
    tracemalloc.start()
    t0 = time.perf_counter()

    # 1. Predicate pushdown + column pruning temprano (descarta extra_notes y filas cancelled antes de joins)
    needed_cols = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "store_id",
        "channel",
        "quantity",
        "unit_price",
        "discount_pct",
    ]
    completed = clean_orders.loc[clean_orders["status"] == "completed", needed_cols].copy()

    # 2. Column pruning en lectura Parquet (solo columnas necesarias para broadcast lookup)
    products_df = pd.read_parquet(products_parquet, columns=["product_id", "category", "unit_cost"])
    stores_df = pd.read_parquet(stores_parquet, columns=["store_id", "region"])

    # 3. Broadcast-style O(1) dictionary mapping (evita shuffle join con dimensiones pequeñas)
    prod_cat_map = dict(zip(products_df["product_id"], products_df["category"]))
    prod_cost_map = dict(zip(products_df["product_id"], products_df["unit_cost"]))
    store_reg_map = dict(zip(stores_df["store_id"], stores_df["region"]))

    completed["category"] = completed["product_id"].map(prod_cat_map)
    completed["unit_cost"] = completed["product_id"].map(prod_cost_map)
    completed["region"] = completed["store_id"].map(store_reg_map)
    completed = completed.dropna(subset=["category", "region", "unit_cost"]).copy()

    # 4. Early Aggregation sobre web_events antes del join (reduce cardinalidad a 1 fila por order_id)
    if not web_events.empty:
        ev_agg = web_events.groupby("order_id", sort=False)["latency_ms"].mean().round(2)
        completed["avg_event_latency_ms"] = completed["order_id"].map(ev_agg).fillna(0.0)
    else:
        completed["avg_event_latency_ms"] = 0.0

    # 5. Cómputo vectorizado en NumPy (sin Python row-wise apply)
    qty_arr = completed["quantity"].to_numpy(dtype=np.float64)
    price_arr = completed["unit_price"].to_numpy(dtype=np.float64)
    disc_arr = completed["discount_pct"].to_numpy(dtype=np.float64)
    unit_cost_arr = completed["unit_cost"].to_numpy(dtype=np.float64)

    gross_arr = np.round(qty_arr * price_arr, 2)
    disc_amt_arr = np.round(gross_arr * (disc_arr / 100.0), 2)
    net_arr = np.round(gross_arr - disc_amt_arr, 2)
    cogs_arr = np.round(qty_arr * unit_cost_arr, 2)
    margin_arr = np.round(net_arr - cogs_arr, 2)

    completed["net_amount"] = net_arr
    completed["gross_margin"] = margin_arr

    # 6. Ventanas analíticas optimizadas (7 días calendario reales rolling revenue por región + ranking)
    daily_reg = (
        completed.groupby(["region", "order_date"], sort=True)["net_amount"]
        .sum()
        .reset_index()
    )
    daily_reg["_dt"] = pd.to_datetime(daily_reg["order_date"], format="%Y-%m-%d")
    daily_reg = daily_reg.sort_values(["region", "_dt"])
    rolling_7d = (
        daily_reg.set_index("_dt")
        .groupby("region", sort=False)["net_amount"]
        .rolling("7D", min_periods=1)
        .sum()
        .round(2)
        .reset_index()
        .rename(columns={"net_amount": "region_7d_rolling_revenue"})
    )
    rolling_7d["order_date"] = rolling_7d["_dt"].dt.strftime("%Y-%m-%d")
    rolling_lookup = dict(
        zip(
            zip(rolling_7d["region"], rolling_7d["order_date"]),
            rolling_7d["region_7d_rolling_revenue"],
        )
    )
    completed["region_7d_rolling_revenue"] = [
        rolling_lookup[(r, d)] for r, d in zip(completed["region"], completed["order_date"])
    ]

    prod_cat = completed.groupby(["category", "product_id"], sort=False)["net_amount"].sum().reset_index()
    prod_cat["category_product_rank"] = (
        prod_cat.groupby("category", sort=False)["net_amount"]
        .rank(method="dense", ascending=False)
        .astype("int64")
    )
    rank_lookup = dict(
        zip(zip(prod_cat["category"], prod_cat["product_id"]), prod_cat["category_product_rank"])
    )
    completed["category_product_rank"] = [
        rank_lookup[(c, p)] for c, p in zip(completed["category"], completed["product_id"])
    ]

    out_cols = [
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "category",
        "store_id",
        "region",
        "channel",
        "quantity",
        "net_amount",
        "gross_margin",
        "avg_event_latency_ms",
        "region_7d_rolling_revenue",
        "category_product_rank",
    ]
    result = completed[out_cols].reset_index(drop=True)

    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    _, peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    rev = round(float(result["net_amount"].sum()), 2)
    margin = round(float(result["gross_margin"].sum()), 2)
    rps = round(len(clean_orders) / (elapsed_ms / 1000.0), 1) if elapsed_ms > 0 else 0.0
    return result, StrategyBenchmark(
        strategy_name="optimized_pushdown_broadcast_vectorized",
        duration_ms=elapsed_ms,
        peak_mem_kb=round(peak / 1024.0, 1),
        rows_processed=len(clean_orders),
        throughput_rps=rps,
        total_completed_revenue=rev,
        total_completed_margin=margin,
    )


def _enrich_for_governed_parquet(df: pd.DataFrame, run_id: str) -> Any:
    """Seudonimiza customer_id (SHA-256 en Rust paralelo) y agrega metadatos de linaje Parquet."""
    unique_custs = [str(c) for c in df["customer_id"].unique().tolist()]
    if _hash_pii_batch_rs is not None and unique_custs:
        hashes = _hash_pii_batch_rs(unique_custs)
        sha_map = dict(zip(unique_custs, hashes))
    else:
        sha_map = {c: hashlib.sha256(c.strip().lower().encode("utf-8")).hexdigest() for c in unique_custs}

    if _pl is not None:
        pl_df = _pl.from_pandas(df)
        return pl_df.with_columns(
            _pl.col("customer_id").cast(_pl.String).replace_strict(sha_map).alias("customer_id_sha256"),
            _pl.lit(run_id).alias("_run_id"),
            _pl.lit("confidential_pseudonymized").alias("_data_classification"),
        )
    out = df.copy()
    out["customer_id_sha256"] = out["customer_id"].astype(str).map(sha_map)
    out["_run_id"] = run_id
    out["_data_classification"] = "confidential_pseudonymized"
    return out


def run_local_benchmark(
    config: SparkPipelineConfig,
    dataset_paths: GeneratedDatasetPaths | None = None,
) -> DistributedBenchmarkReport:
    """Ejecuta generación, validación, análisis de skew, comparativa de optimización y export Parquet."""
    run_id = str(uuid.uuid4())
    paths = dataset_paths or generate_multi_format_dataset(
        output_dir=config.input_data_dir,
        num_orders=config.dataset_rows,
        seed=config.dataset_seed,
        skew_hot_ratio=config.skew_hot_ratio,
        parquet_codec=config.parquet_codec,
    )

    clean_orders, quarantine_df, rows_read, duplicates_removed = _clean_orders_csv(
        paths.orders_csv, config.max_input_file_mb
    )
    if not quarantine_df.empty:
        q_file = _save_quarantine(quarantine_df, config.quarantine_dir, run_id)
        q_pq = write_quarantine_parquet(
            quarantine_df, config.quarantine_dir, run_id, codec=config.parquet_codec
        )
        logger.warning(
            "Filas inválidas en cuarentena (%d): CSV=%s | Parquet=%s",
            len(quarantine_df),
            q_file,
            q_pq,
        )

    web_events = _read_web_events_jsonl(paths.web_events_jsonl, config.max_input_file_mb)
    check_file_size(paths.products_parquet, config.max_input_file_mb)
    check_file_size(paths.stores_parquet, config.max_input_file_mb)

    skew_report = evaluate_skew_and_salting(
        clean_orders,
        key_column="customer_id",
        num_partitions=config.num_partitions,
        salt_buckets=config.salt_buckets,
        seed=config.dataset_seed,
    )

    opt_df, opt_bench = _compute_analytics_optimized(
        clean_orders, web_events, paths.products_parquet, paths.stores_parquet
    )
    if config.skip_unoptimized:
        unopt_df, unopt_bench = opt_df, StrategyBenchmark(
            strategy_name="skipped_fast_mode",
            duration_ms=opt_bench.duration_ms,
            peak_mem_kb=opt_bench.peak_mem_kb,
            rows_processed=opt_bench.rows_processed,
            throughput_rps=opt_bench.throughput_rps,
            total_completed_revenue=opt_bench.total_completed_revenue,
            total_completed_margin=opt_bench.total_completed_margin,
        )
        equivalence_ok = True
    else:
        unopt_df, unopt_bench = _compute_analytics_unoptimized(
            clean_orders, web_events, paths.products_parquet, paths.stores_parquet
        )
        equivalence_ok = (
            len(unopt_df) == len(opt_df)
            and abs(unopt_bench.total_completed_revenue - opt_bench.total_completed_revenue) <= 0.01
            and abs(unopt_bench.total_completed_margin - opt_bench.total_completed_margin) <= 0.01
        )

    governed_df = _enrich_for_governed_parquet(opt_df, run_id=run_id)
    pq_summary = write_hive_partitioned_parquet(
        governed_df,
        config.output_parquet_dir,
        OUTPUT_PARQUET_SCHEMA,
        codec=config.parquet_codec,
    )
    if not pq_summary.verified_readback_ok:
        raise RuntimeError("Fallo de verificación de lectura (readback) del dataset Parquet Hive.")

    parts_written = pq_summary.partitions_written
    out_bytes = pq_summary.total_bytes
    speedup = round(unopt_bench.duration_ms / opt_bench.duration_ms, 2) if opt_bench.duration_ms > 0 else 1.0
    comp_ratio = round(paths.input_total_bytes / out_bytes, 2) if out_bytes > 0 else 0.0

    logger.info(
        "Benchmark distribuido completo | filas=%d | unopt=%.1fms | opt=%.1fms | speedup=%.2fx | "
        "skew=%.2f->%.2f | parquet(%s)=%.2fx (%d filas ok) | equiv=%s",
        rows_read,
        unopt_bench.duration_ms,
        opt_bench.duration_ms,
        speedup,
        skew_report.before_salting.skew_ratio,
        skew_report.after_salting.skew_ratio,
        pq_summary.codec,
        comp_ratio,
        pq_summary.total_rows,
        equivalence_ok,
    )

    return DistributedBenchmarkReport(
        run_id=run_id,
        engine="local",
        input_orders_rows=rows_read,
        valid_orders_rows=len(clean_orders),
        quarantined_rows=len(quarantine_df),
        duplicates_removed=duplicates_removed,
        web_events_rows=len(web_events),
        input_total_bytes=paths.input_total_bytes,
        output_parquet_bytes=out_bytes,
        compression_ratio=comp_ratio,
        parquet_partitions_written=parts_written,
        unoptimized=unopt_bench,
        optimized=opt_bench,
        speedup_factor=speedup,
        equivalence_ok=equivalence_ok,
        skew_report=skew_report,
        parquet_summary=pq_summary,
    )
