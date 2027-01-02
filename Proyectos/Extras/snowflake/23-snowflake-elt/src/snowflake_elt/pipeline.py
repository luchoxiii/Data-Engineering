"""CLI y orquestador principal del Proyecto 23 (snowflake-elt)."""

from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path

from .cdc_engine import CdcTransformResult, export_gold_csv, run_stream_task_and_dynamic_table
from .config import SnowflakeEltConfig, load_config, validate_snowflake_cloud_requirements
from .logger import configure_logging, get_logger
from .security import rust_acceleration_status, safe_subpath
from .stage_loader import CopyIntoResult, execute_copy_into
from .validator import validate_snowflake_assets

LOGGER = get_logger("snowflake_elt.pipeline")


@dataclass(frozen=True)
class SnowflakeEltRunSummary:
    run_id: str
    execution_mode: str
    target_lag: str
    copy_into: CopyIntoResult
    cdc_transform: CdcTransformResult
    warehouse_db_path: str
    rust_acceleration: dict[str, bool]
    csv_export_path: str | None = None


def _ensure_snowflake_cloud_ready(config: SnowflakeEltConfig) -> None:
    """Política fail-closed para modo snowflake: exige snowflake-connector-python y variables SNOWFLAKE_*."""
    missing_env = validate_snowflake_cloud_requirements(config)
    try:
        has_connector = importlib.util.find_spec("snowflake.connector") is not None
    except ModuleNotFoundError:
        has_connector = False
    problems: list[str] = []
    if not has_connector:
        problems.append("paquete 'snowflake-connector-python' no instalado (instalar con pip install '.[snowflake]')")
    if missing_env:
        problems.append(f"variables faltantes o inválidas: {', '.join(missing_env)}")
    if problems:
        raise RuntimeError(
            "EXECUTION_MODE=snowflake bloqueado (fail-closed): " + "; ".join(problems)
        )
    raise RuntimeError(
        "EXECUTION_MODE=snowflake requiere conexión remota activa a Snowflake "
        "(ejecutar sql/01_snowflake_elt_objects.sql vía SnowSQL o scripts/deploy_snowflake_elt.ps1)."
    )


def run_snowflake_elt(
    config: SnowflakeEltConfig,
    *,
    stage_dir: Path | None = None,
    export_csv: bool = False,
    run_id: str | None = None,
) -> SnowflakeEltRunSummary:
    """Ejecuta el pipeline ELT Snowflake (Stage -> COPY INTO Manifest -> Quarantine -> Stream CDC -> Task MERGE -> Dynamic Table)."""
    if config.execution_mode == "snowflake":
        _ensure_snowflake_cloud_ready(config)

    effective_run_id = run_id or f"sf-{uuid.uuid4().hex[:12]}"
    active_stage = (stage_dir or config.stage_dir).resolve()
    LOGGER.info("Iniciando Snowflake ELT run_id=%s stage=%s", effective_run_id, active_stage)

    copy_res = execute_copy_into(active_stage, config.warehouse_db_path)
    cdc_res = run_stream_task_and_dynamic_table(
        config.warehouse_db_path,
        config.parquet_dir,
        copy_result=copy_res,
        run_id=effective_run_id,
    )

    csv_path_str: str | None = None
    if export_csv:
        csv_target = safe_subpath(config.exports_dir, f"dt_gold_daily_revenue_{effective_run_id}.csv")
        export_gold_csv(config.warehouse_db_path, csv_target)
        csv_path_str = str(csv_target)

    summary = SnowflakeEltRunSummary(
        run_id=effective_run_id,
        execution_mode=config.execution_mode,
        target_lag=config.target_lag,
        copy_into=copy_res,
        cdc_transform=cdc_res,
        warehouse_db_path=str(config.warehouse_db_path),
        rust_acceleration=rust_acceleration_status(),
        csv_export_path=csv_path_str,
    )
    LOGGER.info(
        "Snowflake ELT completado: files_loaded=%d skipped=%d cdc=%d recon_delta=%.4f",
        copy_res.files_loaded,
        copy_res.files_skipped_manifest,
        cdc_res.cdc_rows_consumed,
        cdc_res.reconciliation_delta,
    )
    return summary


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="snowflake-elt",
        description="Proyecto 23 — Modern Cloud ELT on Snowflake (Stages, COPY INTO, Quarantine, Streams CDC, Tasks & Dynamic Tables)",
    )
    parser.add_argument("--validate-snowflake", action="store_true", help="Valida blueprint SQL Snowflake, stage, Containerfile y script PS1.")
    parser.add_argument("--stage-dir", default=None, help="Directorio Stage alternativo con CSV/JSONL.")
    parser.add_argument("--export-csv", action="store_true", help="Exporta Dynamic Table Gold a CSV sanitizado (CWE-1236).")
    parser.add_argument("--json-summary", action="store_true", help="Emite resumen JSON limpio en stdout.")
    return parser


def main(argv: list[str] | None = None) -> int:
    configure_logging()
    args = build_parser().parse_args(argv)
    config = load_config()

    if args.validate_snowflake:
        report = validate_snowflake_assets(config.project_root)
        if args.json_summary:
            print(json.dumps(asdict(report), indent=2, ensure_ascii=False))
        else:
            print(f"Snowflake validation passed={report.passed} | checks={len(report.checks_passed)} | issues={len(report.issues)}")
            for issue in report.issues:
                print(f"  - {issue}", file=sys.stderr)
        return 0 if report.passed else 1

    stage_override = Path(args.stage_dir) if args.stage_dir else None
    summary = run_snowflake_elt(config, stage_dir=stage_override, export_csv=args.export_csv)
    if args.json_summary:
        print(json.dumps(asdict(summary), indent=2, ensure_ascii=False))
    else:
        print(
            f"[snowflake-elt] run_id={summary.run_id} loaded={summary.copy_into.rows_loaded_raw} "
            f"quarantined={summary.copy_into.rows_quarantined} cdc={summary.cdc_transform.cdc_rows_consumed} "
            f"silver={summary.cdc_transform.silver_rows_total} recon_delta={summary.cdc_transform.reconciliation_delta}"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
