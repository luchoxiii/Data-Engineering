"""Optimización Delta Lake (Compaction + Z-Order) y benchmark real antes vs después."""

from __future__ import annotations

import time
from dataclasses import dataclass

from deltalake import DeltaTable

from lakehouse.config import LakehouseConfig
from lakehouse.logger import get_logger
from lakehouse.security import safe_table_path

logger = get_logger(__name__)


@dataclass(frozen=True)
class OptimizationBenchmark:
    table_name: str
    version_before: int
    version_after: int
    files_before: int
    files_after: int
    read_ms_before: float
    read_ms_after: float


def _measure_read_ms(table_path: str, iterations: int = 3) -> float:
    start = time.perf_counter()
    for _ in range(iterations):
        _ = DeltaTable(table_path).to_pyarrow_table(engine="datafusion")
    return round(((time.perf_counter() - start) / iterations) * 1000.0, 2)


def optimize_silver_and_benchmark(config: LakehouseConfig) -> OptimizationBenchmark:
    """Mide archivos y latencia de lectura antes y después de `optimize.z_order` en Silver."""
    silver_path = safe_table_path(
        config.lakehouse_root_dir, config.unity_catalog.silver_schema, "orders"
    )
    path_str = str(silver_path)

    dt_before = DeltaTable(path_str)
    version_before = dt_before.version()
    files_before = len(dt_before.file_uris())
    read_ms_before = _measure_read_ms(path_str)

    dt_before.optimize.z_order(["customer_id", "category"])

    dt_after = DeltaTable(path_str)
    version_after = dt_after.version()
    files_after = len(dt_after.file_uris())
    read_ms_after = _measure_read_ms(path_str)

    logger.info(
        "Delta OPTIMIZE Z-ORDER | v%d->v%d | archivos=%d->%d | lectura=%.2fms->%.2fms",
        version_before,
        version_after,
        files_before,
        files_after,
        read_ms_before,
        read_ms_after,
    )
    return OptimizationBenchmark(
        table_name=f"{config.unity_catalog.catalog}.{config.unity_catalog.silver_schema}.orders",
        version_before=version_before,
        version_after=version_after,
        files_before=files_before,
        files_after=files_after,
        read_ms_before=read_ms_before,
        read_ms_after=read_ms_after,
    )
