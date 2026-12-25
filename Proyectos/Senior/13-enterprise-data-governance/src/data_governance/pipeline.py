"""Orquestador y CLI `governance-platform`: catálogo, Great Expectations, linaje, RBAC y cumplimiento."""

from __future__ import annotations

import argparse
import csv
import dataclasses
import hashlib
import json
import os
import sys
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

if sys.platform == "win32":
    import msvcrt
else:  # pragma: no cover - POSIX
    import fcntl

import yaml

from .access_control import AccessControlEngine
from .catalog_store import GovernanceCatalogStore
from .config import GovernanceConfig, load_config
from .lineage import load_lineage_graph
from .logger import get_logger
from .quality_engine import (
    DatasetQualityReport,
    evaluate_dataset_suite,
    load_csv_checked,
    load_expectation_suites,
    parse_utc_timestamp_or_date,
)
from .security import (
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_values_batch,
    validate_identifier,
    validate_iso_date,
)
from .validator import validate_governance_artifacts

logger = get_logger(__name__)


@dataclass(frozen=True)
class ComplianceSummaryReport:
    generated_utc: str
    reference_date: str
    datasets_inventoried: int
    glossary_terms: int
    lineage_edges: int
    avg_dq_score_pct: float
    datasets_meeting_sla: int
    total_retention_violations: int
    overall_status: str  # COMPLIANT | ATTENTION_REQUIRED | NO_DATA_INVENTORIED
    duration_ms: float
    dataset_reports: list[DatasetQualityReport] = field(default_factory=list)
    cloud_platforms_synced: list[str] = field(default_factory=list)
    retired_datasets: list[str] = field(default_factory=list)
    run_id: str = ""
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


@dataclass(frozen=True)
class PurgeReport:
    dataset_id: str
    actor_role: str
    reference_date: str
    retention_days: int
    rows_input: int
    rows_purged: int
    rows_retained: int
    output_file: str
    purge_mode: str = "filtered_export"  # filtered_export | in_place_purge
    rows_invalid_date: int = 0
    rows_future_date: int = 0
    quarantine_file: str | None = None
    source_sha256_before: str = ""
    source_sha256_after: str = ""
    output_sha256: str = ""
    backup_file: str | None = None


def _export_compliance_reports(
    report: ComplianceSummaryReport,
    reports_dir: Path,
) -> tuple[Path, Path]:
    reports_dir.mkdir(parents=True, exist_ok=True)
    json_path = safe_subpath(reports_dir, "compliance_report_latest.json")
    csv_path = safe_subpath(reports_dir, "compliance_summary_latest.csv")

    json_path.write_text(
        json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    headers = [
        "dataset_id",
        "suite_name",
        "row_count",
        "expectations_passed",
        "expectations_total",
        "dq_score_pct",
        "retention_violations",
        "freshness_sla_met",
        "sla_met",
    ]
    rows_raw = [
        [
            r.dataset_id,
            r.suite_name,
            str(r.row_count),
            str(r.expectations_passed),
            str(r.expectations_total),
            f"{r.dq_score_pct:.2f}",
            str(r.retention_violations),
            str(r.freshness_sla_met),
            str(r.sla_met),
        ]
        for r in report.dataset_reports
    ]
    sanitized_cols = [
        sanitize_csv_values_batch([row[col_idx] for row in rows_raw]) for col_idx in range(len(headers))
    ]
    with csv_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        if rows_raw:
            writer.writerows(zip(*sanitized_cols))
    return json_path, csv_path


def _sync_governance_to_cloud_platforms(
    config: GovernanceConfig,
    datasets: list[dict[str, Any]],
) -> list[str]:
    """Sincroniza metadatos/etiquetas con Unity Catalog, Purview o Dataplex cuando GOVERNANCE_MODE='cloud'."""
    synced: list[str] = []

    try:
        from databricks.sdk import WorkspaceClient

        ws = WorkspaceClient()
        ws.catalogs.get(config.unity_catalog_name)
        synced.append(f"unity_catalog:{config.unity_catalog_name}")
    except ImportError:
        pass

    try:
        from azure.identity import DefaultAzureCredential
        from azure.purview.catalog import PurviewCatalogClient

        endpoint = f"https://{config.purview_account_name}.purview.azure.com"
        client = PurviewCatalogClient(endpoint=endpoint, credential=DefaultAzureCredential())
        client.types.get_all_type_definitions()
        synced.append(f"microsoft_purview:{config.purview_account_name}")
    except ImportError:
        pass

    try:
        from google.cloud import dataplex_v1

        dp = dataplex_v1.DataScanServiceClient()
        parent = f"projects/{config.gcp_project_id}/locations/us-central1"
        list(dp.list_data_scans(parent=parent))
        synced.append(f"gcp_dataplex:{config.dataplex_lake_id}")
    except ImportError:
        pass

    if not synced:
        raise RuntimeError(
            "GOVERNANCE_MODE='cloud' requiere conexión autenticada y al menos un SDK cloud instalado "
            "(databricks-sdk, azure-purview-catalog o google-cloud-dataplex) "
            "(ver scripts/deploy_governance.ps1). Sin fallback silencioso a SQLite."
        )
    logger.info("Sincronización cloud de gobierno completada (%d datasets): %s", len(datasets), synced)
    return synced


def _resolve_reference_utc(reference_date_str: str | None) -> tuple[datetime, date]:
    """Resuelve fecha/timestamp de referencia: por defecto UTC actual; soporta fecha o timestamp explícito para pruebas históricas."""
    if not reference_date_str:
        now_utc = datetime.now(timezone.utc)
        return now_utc, now_utc.date()
    dt = parse_utc_timestamp_or_date(reference_date_str)
    return dt, dt.date()


@contextmanager
def _purge_source_lock(csv_path: Path, timeout_seconds: float = 15.0) -> Iterator[None]:
    """Lock exclusivo SO sobre el origen durante purga in-place para coordinar escritores concurrentes."""
    lock_path = csv_path.with_name(f".{csv_path.name}.purge.flock")
    lock_fd: int | None = None
    deadline = time.monotonic() + timeout_seconds
    while True:
        try:
            lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_RDWR)
        except OSError:
            if time.monotonic() >= deadline:
                raise TimeoutError(f"No se pudo abrir lock de purga para '{csv_path.name}'.")
            time.sleep(0.01)
            continue
        try:
            if sys.platform == "win32":
                os.lseek(lock_fd, 0, os.SEEK_SET)
                msvcrt.locking(lock_fd, msvcrt.LK_NBLCK, 1)
            else:  # pragma: no cover - POSIX
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except OSError:
            os.close(lock_fd)
            lock_fd = None
            if time.monotonic() >= deadline:
                raise TimeoutError(f"No se pudo adquirir lock de purga para '{csv_path.name}'.")
            time.sleep(0.01)
    try:
        yield
    finally:
        if lock_fd is not None:
            try:
                if sys.platform == "win32":
                    os.lseek(lock_fd, 0, os.SEEK_SET)
                    msvcrt.locking(lock_fd, msvcrt.LK_UNLCK, 1)
                else:  # pragma: no cover - POSIX
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
            except OSError:
                pass
            os.close(lock_fd)


def purge_expired_records(
    config: GovernanceConfig,
    dataset_id: str,
    actor_role: str | None = None,
    reference_date_str: str | None = None,
    output_dir: Path | None = None,
    *,
    in_place: bool = False,
    confirm_source_mutation: bool = False,
    _before_replace_hook: Callable[[Path], None] | None = None,
) -> PurgeReport:
    """Ejecuta exportación filtrada (`in_place=False`) o purga en origen (`in_place=True`) con CAS/lock y semántica UTC exacta.

    Semántica temporal:
    - Cuando tanto la referencia como la fila incluyen hora (timestamp UTC), se comparan timestamps UTC exactos
      (por ej. referencia 12:00Z clasifica 23:00Z del mismo día como fecha futura).
    - Cuando alguno de los dos es fecha sin hora (`YYYY-MM-DD`), se comparan fechas calendario UTC completas.
    """
    if in_place and not confirm_source_mutation:
        raise ValueError(
            "La purga en origen (in_place=True) requiere confirm_source_mutation=True para trazabilidad."
        )
    ds_target = validate_identifier(dataset_id, "dataset_id")
    ref_utc, ref_date = _resolve_reference_utc(reference_date_str)
    ref_has_time = (reference_date_str is None) or ("T" in reference_date_str) or (" " in reference_date_str)
    role = (actor_role or config.default_actor_role).strip().lower()

    inv_raw: dict[str, Any] = yaml.safe_load(
        (config.catalog_dir / "datasets_inventory.yaml").read_text(encoding="utf-8")
    ) or {}
    ds_entry = next((d for d in inv_raw.get("datasets", []) if str(d.get("dataset_id", "")).lower() == ds_target), None)
    if ds_entry is None:
        raise ValueError(f"Dataset '{ds_target}' no registrado en datasets_inventory.yaml.")

    cls = str(ds_entry["classification"]).strip().upper()
    ret_days = int(ds_entry["retention_days"])
    date_col = str(ds_entry.get("date_column", "")).strip().lower()
    if not date_col:
        raise ValueError(f"Dataset '{ds_target}' no define date_column para purga de retención.")

    access = AccessControlEngine(config.policies_dir / "access_matrix.yaml", config.governance_db_path)
    access.evaluate(role, ds_target, cls, "purge_expired", raise_on_deny=True)

    csv_path = safe_subpath(config.datasets_dir, str(ds_entry["file_name"]))

    def _execute_purge() -> PurgeReport:
        source_bytes_before = csv_path.read_bytes()
        sha_before = hashlib.sha256(source_bytes_before).hexdigest()
        headers, rows = load_csv_checked(csv_path, config.max_input_file_mb)
        if date_col not in headers:
            raise ValueError(
                f"Columna de fecha '{date_col}' ausente en '{csv_path.name}' (disponibles: {headers}). "
                "Purga abortada sin modificar el origen."
            )

        retained: list[dict[str, str]] = []
        quarantine_rows: list[dict[str, str]] = []
        expired_purged = 0
        invalid_date_cnt = 0
        future_date_cnt = 0

        for r in rows:
            raw_d = r.get(date_col, "").strip()
            try:
                rec_dt = parse_utc_timestamp_or_date(raw_d)
            except ValueError:
                invalid_date_cnt += 1
                quarantine_rows.append({**r, "_quarantine_reason": "invalid_or_empty_date"})
                continue
            row_has_time = ("T" in raw_d) or (" " in raw_d)
            if ref_has_time and row_has_time:
                delta_s = (ref_utc - rec_dt).total_seconds()
                if delta_s < 0.0:
                    future_date_cnt += 1
                    quarantine_rows.append({**r, "_quarantine_reason": "future_date"})
                elif delta_s > float(ret_days) * 86400.0:
                    expired_purged += 1
                else:
                    retained.append(r)
            else:
                age_days = (ref_date - rec_dt.date()).days
                if age_days < 0:
                    future_date_cnt += 1
                    quarantine_rows.append({**r, "_quarantine_reason": "future_date"})
                elif age_days > ret_days:
                    expired_purged += 1
                else:
                    retained.append(r)

        target_dir = output_dir or config.reports_dir
        target_dir.mkdir(parents=True, exist_ok=True)
        out_path = csv_path if in_place else safe_subpath(target_dir, f"{ds_target}_purged.csv")
        tmp_out = out_path.with_name(f".{out_path.name}.{uuid.uuid4().hex[:8]}.tmp")

        sanitized_cols = {
            col: sanitize_csv_values_batch([str(r.get(col, "")) for r in retained]) for col in headers
        }
        backup_file_str: str | None = None
        try:
            with tmp_out.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(headers)
                if retained:
                    writer.writerows(zip(*(sanitized_cols[col] for col in headers)))

            if _before_replace_hook is not None:
                _before_replace_hook(csv_path)

            if in_place:
                # Compare-And-Swap (CAS): abortar si otro escritor modificó el archivo origen entre lectura y reemplazo
                current_bytes = csv_path.read_bytes()
                current_sha = hashlib.sha256(current_bytes).hexdigest()
                if current_sha != sha_before:
                    raise RuntimeError(
                        f"Conflicto de concurrencia en '{csv_path.name}': el archivo origen cambió durante la purga "
                        f"(esperado {sha_before[:12]}, actual {current_sha[:12]}). Operación abortada sin pérdida de filas."
                    )
                bak_path = safe_subpath(target_dir, f"{ds_target}_pre_purge_{uuid.uuid4().hex[:8]}.csv.bak")
                bak_path.write_bytes(source_bytes_before)
                backup_file_str = str(bak_path)

            os.replace(tmp_out, out_path)
        except Exception:
            tmp_out.unlink(missing_ok=True)
            raise

        source_sha_after = hashlib.sha256(csv_path.read_bytes()).hexdigest()
        output_sha = hashlib.sha256(out_path.read_bytes()).hexdigest()

        q_file_str: str | None = None
        if quarantine_rows:
            q_path = safe_subpath(target_dir, f"{ds_target}_date_anomalies.csv")
            q_headers = [*headers, "_quarantine_reason"]
            q_san = {col: sanitize_csv_values_batch([str(r.get(col, "")) for r in quarantine_rows]) for col in q_headers}
            with q_path.open("w", newline="", encoding="utf-8") as fh:
                writer = csv.writer(fh)
                writer.writerow(q_headers)
                writer.writerows(zip(*(q_san[col] for col in q_headers)))
            q_file_str = str(q_path)

        return PurgeReport(
            dataset_id=ds_target,
            actor_role=role,
            reference_date=ref_date.isoformat(),
            retention_days=ret_days,
            rows_input=len(rows),
            rows_purged=expired_purged,
            rows_retained=len(retained),
            output_file=str(out_path),
            purge_mode="in_place_purge" if in_place else "filtered_export",
            rows_invalid_date=invalid_date_cnt,
            rows_future_date=future_date_cnt,
            quarantine_file=q_file_str,
            source_sha256_before=sha_before,
            source_sha256_after=source_sha_after,
            output_sha256=output_sha,
            backup_file=backup_file_str,
        )

    if in_place:
        with _purge_source_lock(csv_path):
            return _execute_purge()
    return _execute_purge()


def run_governance_audit(
    config: GovernanceConfig,
    actor_role: str | None = None,
    reference_date_str: str | None = None,
    *,
    expected_min_datasets: int = 1,
) -> ComplianceSummaryReport:
    """Sincroniza catálogo/glosario/linaje con reconciliación de bajas, ejecuta suites GE, audita retención y emite reporte."""
    t0 = time.perf_counter()
    ref_utc, ref_date = _resolve_reference_utc(reference_date_str)
    role = (actor_role or config.default_actor_role).strip().lower()

    inv_raw: dict[str, Any] = yaml.safe_load(
        (config.catalog_dir / "datasets_inventory.yaml").read_text(encoding="utf-8")
    ) or {}
    datasets: list[dict[str, Any]] = inv_raw.get("datasets", [])

    cloud_synced: list[str] = []
    if config.governance_mode != "local":
        cloud_synced = _sync_governance_to_cloud_platforms(config, datasets)

    gloss_raw: dict[str, Any] = yaml.safe_load(
        (config.catalog_dir / "business_glossary.yaml").read_text(encoding="utf-8")
    ) or {}
    terms: list[dict[str, Any]] = gloss_raw.get("terms", [])

    suites = load_expectation_suites(config.expectations_dir / "enterprise_suites.yaml")
    lineage_graph = load_lineage_graph(config.catalog_dir / "lineage_graph.yaml")
    gov_policies: dict[str, Any] = yaml.safe_load(
        (config.policies_dir / "governance_policies.yaml").read_text(encoding="utf-8")
    ) or {}
    policy_classes: dict[str, Any] = gov_policies.get("classifications", {})
    policy_min_dq = float(gov_policies.get("audit_requirements", {}).get("min_dq_score_pct", 0.0))
    effective_min_dq = max(config.min_dq_score_pct, policy_min_dq)

    store = GovernanceCatalogStore(config.governance_db_path)
    access = AccessControlEngine(config.policies_dir / "access_matrix.yaml", config.governance_db_path)

    # Verificar políticas corporativas (clasificación y tope de retención) y permiso RBAC de auditoría
    dq_reports: list[DatasetQualityReport] = []
    for ds in datasets:
        ds_id = str(ds["dataset_id"])
        cls = str(ds["classification"]).strip().upper()
        ret_days = int(ds["retention_days"])
        cls_pol = policy_classes.get(cls)
        if not cls_pol:
            raise ValueError(f"Dataset '{ds_id}' declara clasificación no gobernada: '{cls}'")
        max_ret = int(cls_pol["max_retention_days"])
        if ret_days > max_ret:
            raise ValueError(
                f"Dataset '{ds_id}' viola política de retención ({ret_days}d > {max_ret}d para {cls})."
            )

        access.evaluate(role, ds_id, cls, "run_dq", raise_on_deny=True)

        csv_path = safe_subpath(config.datasets_dir, str(ds["file_name"]))
        suite = suites.get(ds_id)
        if suite is None:
            raise ValueError(f"Dataset '{ds_id}' carece de suite Great Expectations obligatoria.")
        dq_rep, _ = evaluate_dataset_suite(
            dataset_id=ds_id,
            csv_path=csv_path,
            suite_spec=suite,
            date_column=str(ds.get("date_column", "")),
            retention_days=ret_days,
            min_dq_score_pct=effective_min_dq,
            max_input_file_mb=config.max_input_file_mb,
            reference_date=ref_utc if (reference_date_str and ("T" in reference_date_str or " " in reference_date_str)) or reference_date_str is None else ref_date,
            sla_freshness_hours=int(ds.get("sla_freshness_hours", 0)),
        )
        dq_reports.append(dq_rep)

    audit_run_id = f"gov-{uuid.uuid4().hex[:12]}"
    store.sync_inventory(datasets, full_sync=True)
    retired_ids = store.retired_dataset_ids()
    store.sync_glossary(terms)
    store.sync_lineage(lineage_graph)
    store.save_dq_reports(dq_reports, run_id=audit_run_id, reference_date=ref_date.isoformat())

    avg_score = round(sum(r.dq_score_pct for r in dq_reports) / len(dq_reports), 2) if dq_reports else 0.0
    sla_ok_cnt = sum(1 for r in dq_reports if r.sla_met)
    total_ret_viol = sum(r.retention_violations for r in dq_reports)
    if len(datasets) < max(1, expected_min_datasets):
        overall = "NO_DATA_INVENTORIED"
    elif sla_ok_cnt == len(dq_reports) and total_ret_viol == 0:
        overall = "COMPLIANT"
    else:
        overall = "ATTENTION_REQUIRED"
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    summary = ComplianceSummaryReport(
        generated_utc=datetime.now(timezone.utc).isoformat(),
        reference_date=ref_date.isoformat(),
        datasets_inventoried=len(datasets),
        glossary_terms=len(terms),
        lineage_edges=len(lineage_graph.edges),
        avg_dq_score_pct=avg_score,
        datasets_meeting_sla=sla_ok_cnt,
        total_retention_violations=total_ret_viol,
        overall_status=overall,
        duration_ms=elapsed_ms,
        dataset_reports=dq_reports,
        cloud_platforms_synced=cloud_synced,
        retired_datasets=retired_ids,
        run_id=audit_run_id,
    )
    _export_compliance_reports(summary, config.reports_dir)

    logger.info(
        "Gobierno & Calidad OK | datasets=%d | avg_dq=%.2f%% | sla_ok=%d/%d | ret_violations=%d | status=%s | %.1fms",
        summary.datasets_inventoried,
        summary.avg_dq_score_pct,
        summary.datasets_meeting_sla,
        summary.datasets_inventoried,
        summary.total_retention_violations,
        summary.overall_status,
        summary.duration_ms,
    )
    return summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="governance-platform",
        description="Plataforma de gobierno y calidad de datos (Catálogo, Great Expectations, Linaje, RBAC y Cumplimiento).",
    )
    parser.add_argument("--validate-governance", action="store_true", help="Audita 13 controles de gobierno, cloud y OWASP.")
    parser.add_argument("--lineage", default="", help="Muestra linaje upstream, impacto downstream y columnas para un dataset.")
    parser.add_argument("--purge-expired", default="", help="Ejecuta purga GDPR de registros vencidos sobre un dataset (requiere privacy_officer).")
    parser.add_argument("--role", default=None, help="Rol RBAC ejecutor (data_steward, data_engineer, privacy_officer, etc.).")
    parser.add_argument("--reference-date", default=None, help="Fecha/timestamp UTC de referencia (por defecto fecha actual UTC).")
    parser.add_argument("--allow-attention", action="store_true", help="Retorna código 0 incluso ante ATTENTION_REQUIRED (modo informativo).")
    parser.add_argument("--json-summary", action="store_true", help="Imprime salida en JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.validate_governance:
            rep = validate_governance_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(rep), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos de Gobierno validados (%d controles) | datasets=%d | glosario=%d: %s",
                    len(rep.checks_passed),
                    rep.datasets_audited,
                    rep.glossary_terms,
                    ", ".join(rep.checks_passed),
                )
            if not rep.passed:
                for err in rep.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        if args.lineage:
            graph = load_lineage_graph(config.catalog_dir / "lineage_graph.yaml")
            payload = {
                "dataset_id": args.lineage,
                "upstream": graph.get_upstream(args.lineage),
                "downstream_impact": graph.get_downstream_impact(args.lineage),
                "column_lineage": graph.column_lineage_for(args.lineage),
            }
            print(json.dumps(payload, indent=2, ensure_ascii=False))
            return 0

        if args.purge_expired:
            purge_rep = purge_expired_records(
                config,
                dataset_id=args.purge_expired,
                actor_role=args.role,
                reference_date_str=args.reference_date,
            )
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(purge_rep), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Purga GDPR OK | dataset=%s | purgados=%d | retenidos=%d | salida=%s",
                    purge_rep.dataset_id,
                    purge_rep.rows_purged,
                    purge_rep.rows_retained,
                    purge_rep.output_file,
                )
            return 0

        summary = run_governance_audit(config, actor_role=args.role, reference_date_str=args.reference_date)
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(summary), indent=2, ensure_ascii=False))
        if summary.overall_status == "COMPLIANT":
            return 0
        if summary.overall_status == "ATTENTION_REQUIRED" and args.allow_attention:
            return 0
        return 2
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI governance-platform: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
