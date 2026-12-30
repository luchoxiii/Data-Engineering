"""Calidad de datos, RBAC Serving, FinOps, Observabilidad SLO/SLA y bitácora WORM inmutable."""

from __future__ import annotations

import csv
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import PlatformConfig
from .ingestion import IngestionResult
from .lakehouse import LakehouseArtifacts
from .security import authorize_action, sanitize_csv_values_batch, validate_run_id

AUDIT_WORM_DDL = """
CREATE TABLE IF NOT EXISTS platform_runs (
    run_id TEXT PRIMARY KEY,
    executed_utc TEXT NOT NULL,
    platform_env TEXT NOT NULL,
    bronze_count INTEGER NOT NULL,
    silver_count INTEGER NOT NULL,
    dlq_count INTEGER NOT NULL,
    error_rate REAL NOT NULL,
    reconciliation_delta REAL NOT NULL,
    p95_latency_ms REAL NOT NULL,
    slo_status TEXT NOT NULL,
    estimated_monthly_usd REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS slo_alerts (
    alert_id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    created_utc TEXT NOT NULL,
    metric TEXT NOT NULL,
    severity TEXT NOT NULL,
    details TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_platform_runs_no_update
BEFORE UPDATE ON platform_runs
BEGIN
    SELECT RAISE(ABORT, 'platform_runs es inmutable (WORM audit)');
END;

CREATE TRIGGER IF NOT EXISTS trg_platform_runs_no_delete
BEFORE DELETE ON platform_runs
BEGIN
    SELECT RAISE(ABORT, 'platform_runs es inmutable (WORM audit)');
END;
"""


@dataclass(frozen=True)
class QualityAndSloReport:
    dq_passed: bool
    completeness_ratio: float
    error_rate: float
    reconciliation_delta: float
    p50_latency_ms: float
    p95_latency_ms: float
    p99_latency_ms: float
    slo_status: str  # "HEALTHY" | "BREACHED"
    alerts: list[str]


@dataclass(frozen=True)
class FinOpsEstimate:
    storage_gb_projected: float
    compute_hours_monthly: float
    streaming_gb_monthly: float
    estimated_monthly_usd: float
    optimization_tips: list[str]


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = min(len(ordered) - 1, max(0, int(round((pct / 100.0) * (len(ordered) - 1)))))
    return round(ordered[idx], 2)


def evaluate_quality_and_slo(
    config: PlatformConfig,
    ingestion: IngestionResult,
    lakehouse: LakehouseArtifacts,
    event_latencies_ms: list[float],
) -> QualityAndSloReport:
    total = len(ingestion.bronze_records)
    dlq_cnt = len(ingestion.dlq_records)

    p50 = _percentile(event_latencies_ms, 50)
    p95 = _percentile(event_latencies_ms, 95)
    p99 = _percentile(event_latencies_ms, 99)

    if total == 0:
        return QualityAndSloReport(
            dq_passed=False,
            completeness_ratio=0.0,
            error_rate=1.0,
            reconciliation_delta=lakehouse.reconciliation_delta,
            p50_latency_ms=0.0,
            p95_latency_ms=0.0,
            p99_latency_ms=0.0,
            slo_status="NO_DATA",
            alerts=[f"Sin datos ingeridos (0 < min_expected_records={config.min_expected_records})."],
        )

    error_rate = round(dlq_cnt / total, 4)
    completeness = round(1.0 - error_rate, 4)

    alerts: list[str] = []
    if total < config.min_expected_records:
        alerts.append(f"Volumen insuficiente: {total} < min_expected_records={config.min_expected_records}")
    if error_rate > config.slo_max_error_rate:
        alerts.append(f"SLO error_rate superado: {error_rate:.4f} > {config.slo_max_error_rate:.4f}")
    if lakehouse.reconciliation_delta > 0.01:
        alerts.append(f"Descuadre financiero Silver/Gold/Parquet: delta={lakehouse.reconciliation_delta}")
    if event_latencies_ms and p95 > config.slo_max_p95_latency_ms:
        alerts.append(f"SLO latencia p95 superado: {p95:.2f}ms > {config.slo_max_p95_latency_ms:.2f}ms")

    dq_passed = len(alerts) == 0
    return QualityAndSloReport(
        dq_passed=dq_passed,
        completeness_ratio=completeness,
        error_rate=error_rate,
        reconciliation_delta=lakehouse.reconciliation_delta,
        p50_latency_ms=p50,
        p95_latency_ms=p95,
        p99_latency_ms=p99,
        slo_status="HEALTHY" if dq_passed else "BREACHED",
        alerts=alerts,
    )


def estimate_finops(ingestion: IngestionResult, lakehouse: LakehouseArtifacts) -> FinOpsEstimate:
    """Proyecta costo mensual FinOps (almacenamiento Medallion + cómputo Spark/dbt + streaming)."""
    bytes_total = 0
    for p in (lakehouse.bronze_parquet_path, lakehouse.silver_parquet_path, lakehouse.gold_parquet_path):
        fp = Path(p)
        if fp.exists():
            bytes_total += fp.stat().st_size
    storage_gb = round(max(1.0, (bytes_total / (1024**3)) * 720.0 * 30.0), 2)
    compute_hours = round(max(4.0, (len(ingestion.bronze_records) / 100.0) * 12.0), 2)
    stream_gb = round(max(0.5, sum(1 for r in ingestion.bronze_records if r.get("ingestion_source") == "stream") * 0.05), 2)
    monthly_usd = round(storage_gb * 0.023 + compute_hours * 0.42 + stream_gb * 0.09, 2)

    tips = [
        "Aplicar compresión Parquet Snappy/ZSTD y particionado por event_date en Bronze/Silver.",
        "Habilitar S3 Lifecycle Intelligent-Tiering/Glacier para particiones Bronze > 90 días.",
        "Usar auto-scaling con Spot/Preemptible workers para cargas batch no críticas.",
    ]
    return FinOpsEstimate(
        storage_gb_projected=storage_gb,
        compute_hours_monthly=compute_hours,
        streaming_gb_monthly=stream_gb,
        estimated_monthly_usd=monthly_usd,
        optimization_tips=tips,
    )


def record_worm_audit(
    db_path: Path,
    *,
    run_id: str,
    platform_env: str,
    ingestion: IngestionResult,
    quality: QualityAndSloReport,
    finops: FinOpsEstimate,
) -> None:
    safe_id = validate_run_id(run_id)
    executed_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(db_path), timeout=30.0)) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.executescript(AUDIT_WORM_DDL)
        conn.execute(
            """
            INSERT INTO platform_runs (
                run_id, executed_utc, platform_env, bronze_count, silver_count, dlq_count,
                error_rate, reconciliation_delta, p95_latency_ms, slo_status, estimated_monthly_usd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                safe_id,
                executed_utc,
                platform_env,
                len(ingestion.bronze_records),
                len(ingestion.silver_events),
                len(ingestion.dlq_records),
                quality.error_rate,
                quality.reconciliation_delta,
                quality.p95_latency_ms,
                quality.slo_status,
                finops.estimated_monthly_usd,
            ),
        )
        for alert in quality.alerts:
            conn.execute(
                """
                INSERT INTO slo_alerts (run_id, created_utc, metric, severity, details)
                VALUES (?, ?, ?, ?, ?)
                """,
                (safe_id, executed_utc, "slo_gate", "HIGH", alert),
            )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")


def query_serving_kpis(db_path: Path, *, role: str = "analyst", limit: int = 20) -> list[dict[str, Any]]:
    """Capa de Serving RBAC: consulta KPIs Gold (analyst/engineer/admin) garantizando Deny-by-Default."""
    authorize_action(role, "read_gold")
    safe_limit = max(1, min(int(limit), 500))
    with closing(sqlite3.connect(str(db_path), timeout=30.0)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT event_date, region, currency, channel, orders_count,
                   gross_revenue, avg_order_value, stream_orders_count, batch_orders_count
            FROM mart_platform_kpis
            ORDER BY event_date DESC, gross_revenue DESC
            LIMIT ?
            """,
            (safe_limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def query_silver_customers(db_path: Path, *, role: str = "analyst", limit: int = 10) -> list[dict[str, Any]]:
    """Consulta Silver aplicando enmascaramiento estricto: ningún rol no-admin accede a datos sin máscara."""
    authorize_action(role, "read_masked_silver")
    safe_limit = max(1, min(int(limit), 200))
    with closing(sqlite3.connect(str(db_path), timeout=30.0)) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            """
            SELECT order_id, region, currency, net_amount, customer_id_hash, customer_email_masked
            FROM silver_orders
            ORDER BY event_timestamp_utc DESC
            LIMIT ?
            """,
            (safe_limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def export_sanitized_csv(out_path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(sanitize_csv_values_batch(["" if v is None else str(v) for v in row]))
    return out_path
