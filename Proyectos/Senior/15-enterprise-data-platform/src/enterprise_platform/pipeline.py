"""Orquestador y CLI `enterprise-platform` para el Proyecto 15 (Nivel Senior)."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import PlatformConfig, load_config
from .governance_obs import (
    FinOpsEstimate,
    QualityAndSloReport,
    estimate_finops,
    evaluate_quality_and_slo,
    export_sanitized_csv,
    query_serving_kpis,
    record_worm_audit,
)
from .ingestion import generate_synthetic_workload, ingest_and_clean
from .lakehouse import LakehouseArtifacts, load_persisted_watermark, persist_medallion_lakehouse
from .logger import configure_logging, get_logger
from .security import authorize_action, rust_acceleration_status, safe_subpath, validate_run_id
from .validator import validate_platform_stack


@dataclass(frozen=True)
class PlatformRunSummary:
    run_id: str
    platform_env: str
    serving_role: str
    bronze_count: int
    silver_count: int
    dlq_count: int
    duplicates_removed: int
    late_events_accepted: int
    watermark_utc: str | None
    lakehouse: LakehouseArtifacts
    quality_slo: QualityAndSloReport
    finops: FinOpsEstimate
    serving_kpis_sample: list[dict[str, Any]]
    kpis_csv_path: str
    summary_json_path: str
    rust_acceleration: dict[str, bool]
    stream_watermark_utc: str | None = None
    batch_watermark_utc: str | None = None


def run_enterprise_platform(
    config: PlatformConfig,
    *,
    batch_rows: int = 80,
    stream_events: int = 60,
    serving_role: str | None = None,
    custom_batch: list[dict[str, Any]] | None = None,
    custom_stream: list[dict[str, Any]] | None = None,
) -> PlatformRunSummary:
    """Ejecuta el ciclo end-to-end: Ingesta Batch+Stream -> Medallion Parquet/SQLite -> DQ/SLO/FinOps -> Serving RBAC."""
    if config.execution_mode == "cloud":
        raise RuntimeError(
            "EXECUTION_MODE='cloud' requiere despliegue gestionado (Airflow/Spark/Terraform) "
            "vía scripts/deploy_platform.ps1 sin fallback local silencioso."
        )

    role = (serving_role or config.default_serving_role).strip().lower()
    authorize_action(role, "read_gold")
    run_id = validate_run_id(f"plat-{config.platform_env}-{uuid.uuid4().hex[:10]}")
    if custom_batch is not None or custom_stream is not None:
        batch_data = custom_batch or []
        stream_data = custom_stream or []
    else:
        batch_data, stream_data = generate_synthetic_workload(batch_rows=batch_rows, stream_events=stream_events)

    persisted_stream_wm = load_persisted_watermark(config.serving_db_path, stream_name="orders_stream")
    persisted_batch_wm = load_persisted_watermark(config.serving_db_path, stream_name="orders_batch")
    ingestion = ingest_and_clean(
        batch_data,
        stream_data,
        persisted_watermark_utc=persisted_stream_wm,
        persisted_batch_watermark_utc=persisted_batch_wm,
    )
    lakehouse = persist_medallion_lakehouse(ingestion, config.lakehouse_dir, config.serving_db_path)

    # SLO percentiles calculados sobre latencias de eventos individuales (no duraciones de etapas)
    quality = evaluate_quality_and_slo(config, ingestion, lakehouse, ingestion.event_latencies_ms)
    finops = estimate_finops(ingestion, lakehouse)
    record_worm_audit(
        config.serving_db_path,
        run_id=run_id,
        platform_env=config.platform_env,
        ingestion=ingestion,
        quality=quality,
        finops=finops,
    )

    kpis_sample = query_serving_kpis(config.serving_db_path, role=role, limit=25)
    kpis_csv = export_sanitized_csv(
        safe_subpath(config.reports_dir, f"gold_kpis_{config.platform_env}.csv"),
        [
            "event_date",
            "region",
            "currency",
            "channel",
            "orders_count",
            "gross_revenue",
            "avg_order_value",
            "stream_orders_count",
            "batch_orders_count",
        ],
        [
            [
                r["event_date"],
                r["region"],
                r["currency"],
                r["channel"],
                r["orders_count"],
                r["gross_revenue"],
                r["avg_order_value"],
                r["stream_orders_count"],
                r["batch_orders_count"],
            ]
            for r in kpis_sample
        ],
    )
    summary_path = safe_subpath(config.reports_dir, f"platform_summary_{config.platform_env}.json")
    summary = PlatformRunSummary(
        run_id=run_id,
        platform_env=config.platform_env,
        serving_role=role,
        bronze_count=len(ingestion.bronze_records),
        silver_count=len(ingestion.silver_events),
        dlq_count=len(ingestion.dlq_records),
        duplicates_removed=ingestion.duplicates_removed,
        late_events_accepted=ingestion.late_events_accepted,
        watermark_utc=ingestion.watermark_utc,
        lakehouse=lakehouse,
        quality_slo=quality,
        finops=finops,
        serving_kpis_sample=kpis_sample[:10],
        kpis_csv_path=str(kpis_csv),
        summary_json_path=str(summary_path),
        rust_acceleration=rust_acceleration_status(),
        stream_watermark_utc=ingestion.stream_watermark_utc,
        batch_watermark_utc=ingestion.batch_watermark_utc,
    )
    summary_path.write_text(json.dumps(dataclasses.asdict(summary), indent=2, ensure_ascii=False), encoding="utf-8")
    return summary


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="enterprise-platform",
        description="Proyecto 15 Senior — Plataforma de Datos Empresarial End-to-End (Batch+Stream, Medallion, dbt, RBAC, FinOps/SLO).",
    )
    parser.add_argument("--validate-platform", action="store_true", help="Audita Terraform, Airflow, dbt, Compose, Containerfile y AST.")
    parser.add_argument("--batch-rows", type=int, default=80, help="Cantidad de registros batch sintéticos.")
    parser.add_argument("--stream-events", type=int, default=60, help="Cantidad de eventos streaming sintéticos.")
    parser.add_argument("--role", choices=("analyst", "engineer", "admin"), default=None, help="Rol RBAC para consulta de Serving.")
    parser.add_argument("--finops-report", action="store_true", help="Incluye estimación FinOps destacada en logs.")
    parser.add_argument("--json-summary", action="store_true", help="Imprime salida estructurada JSON.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        cfg = load_config()
        configure_logging(cfg.log_level)
        log = get_logger("enterprise_platform.pipeline")

        if args.validate_platform:
            val = validate_platform_stack(cfg.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(val), indent=2, ensure_ascii=False))
            else:
                log.info("Platform stack validado | passed=%s | checks=%d | issues=%d", val.passed, len(val.checks_passed), len(val.issues))
            return 0 if val.passed else 1

        summary = run_enterprise_platform(
            cfg,
            batch_rows=args.batch_rows,
            stream_events=args.stream_events,
            serving_role=args.role,
        )
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(summary), indent=2, ensure_ascii=False))
        else:
            log.info(
                "Run %s | silver=%d | dlq=%d | slo=%s | delta=%.4f",
                summary.run_id,
                summary.silver_count,
                summary.dlq_count,
                summary.quality_slo.slo_status,
                summary.quality_slo.reconciliation_delta,
            )
            if args.finops_report:
                log.info("FinOps mensual estimado: USD %.2f", summary.finops.estimated_monthly_usd)
        return 0 if summary.quality_slo.dq_passed else 1
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
