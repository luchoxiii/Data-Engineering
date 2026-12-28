"""Evaluación cuantitativa de particionamiento, data skew y mitigación mediante salting."""

from __future__ import annotations

import zlib
from dataclasses import dataclass

import numpy as np
import pandas as pd

try:
    from portfolio_fast_core import (
        hash_partitions_batch as _hash_partitions_batch_rs,
        salted_hash_partitions_batch as _salted_hash_partitions_batch_rs,
    )
except ImportError:  # pragma: no cover - fallback a zlib stdlib
    _hash_partitions_batch_rs = None
    _salted_hash_partitions_batch_rs = None


@dataclass(frozen=True)
class PartitionSkewMetrics:
    num_partitions: int
    partition_counts: list[int]
    max_partition_rows: int
    min_partition_rows: int
    median_partition_rows: float
    skew_ratio: float
    imbalance_pct: float


@dataclass(frozen=True)
class SkewComparisonReport:
    key_column: str
    top_hot_keys: list[dict[str, object]]
    before_salting: PartitionSkewMetrics
    after_salting: PartitionSkewMetrics
    skew_reduction_factor: float


def _hash_partition(keys: pd.Series, num_partitions: int) -> np.ndarray:
    """Particionamiento determinístico tipo HashPartitioner de Spark usando CRC32 (Rust paralelo si disponible)."""
    if _hash_partitions_batch_rs is not None:
        key_list = [str(k) for k in keys]
        return np.asarray(_hash_partitions_batch_rs(key_list, num_partitions), dtype=np.int32)
    return np.fromiter(
        (zlib.crc32(str(k).encode("utf-8")) % num_partitions for k in keys),
        dtype=np.int32,
        count=len(keys),
    )


def _compute_metrics(part_ids: np.ndarray, num_partitions: int) -> PartitionSkewMetrics:
    counts = np.bincount(part_ids, minlength=num_partitions).astype(int)
    max_c = int(counts.max()) if len(counts) else 0
    min_c = int(counts.min()) if len(counts) else 0
    median_c = float(np.median(counts)) if len(counts) else 0.0
    mean_c = float(np.mean(counts)) if len(counts) else 0.0
    skew_ratio = round(max_c / median_c, 2) if median_c > 0 else float(max_c)
    imbalance_pct = round(((max_c - mean_c) / mean_c) * 100.0, 2) if mean_c > 0 else 0.0
    return PartitionSkewMetrics(
        num_partitions=num_partitions,
        partition_counts=counts.tolist(),
        max_partition_rows=max_c,
        min_partition_rows=min_c,
        median_partition_rows=round(median_c, 2),
        skew_ratio=skew_ratio,
        imbalance_pct=imbalance_pct,
    )


def evaluate_skew_and_salting(
    df: pd.DataFrame,
    key_column: str = "customer_id",
    num_partitions: int = 8,
    salt_buckets: int = 8,
    seed: int = 42,
) -> SkewComparisonReport:
    """Evalúa el desequilibrio de particiones por hash directo vs clave compuesta con salting."""
    if df.empty:
        empty = PartitionSkewMetrics(num_partitions, [0] * num_partitions, 0, 0, 0.0, 0.0, 0.0)
        return SkewComparisonReport(key_column, [], empty, empty, 1.0)

    top_counts = df[key_column].value_counts().head(3)
    total = len(df)
    top_hot = [
        {"key": str(k), "rows": int(v), "share_pct": round((int(v) / total) * 100.0, 2)}
        for k, v in top_counts.items()
    ]

    before_parts = _hash_partition(df[key_column], num_partitions)
    before_metrics = _compute_metrics(before_parts, num_partitions)

    if _salted_hash_partitions_batch_rs is not None:
        key_list = [str(k) for k in df[key_column]]
        after_parts = np.asarray(
            _salted_hash_partitions_batch_rs(key_list, num_partitions, salt_buckets, seed),
            dtype=np.int32,
        )
    else:
        rng = np.random.default_rng(seed)
        salts = rng.integers(0, salt_buckets, size=total)
        salted_keys = pd.Series(
            [f"{k}#{s}" for k, s in zip(df[key_column].tolist(), salts.tolist())],
            index=df.index,
        )
        after_parts = _hash_partition(salted_keys, num_partitions)
    after_metrics = _compute_metrics(after_parts, num_partitions)

    reduction = (
        round(before_metrics.skew_ratio / after_metrics.skew_ratio, 2)
        if after_metrics.skew_ratio > 0
        else 1.0
    )
    return SkewComparisonReport(
        key_column=key_column,
        top_hot_keys=top_hot,
        before_salting=before_metrics,
        after_salting=after_metrics,
        skew_reduction_factor=reduction,
    )
