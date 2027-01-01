"""Pipeline E2E y CLI de clasificación NLP de tickets en español con gobernanza PII, SHA-256 y SQLite WAL inmutable."""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import sqlite3
import sys
import uuid
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import NLPTriageConfig, load_config
from .dataset import (
    CleanTicket,
    TicketQuarantineRecord,
    generate_spanish_tickets,
    validate_and_mask_tickets,
)
from .logger import get_logger
from .nlp_model import (
    ModelEvaluationMetrics,
    TriagePrediction,
    load_verified_model,
    predict_and_triage,
    save_verified_model,
    train_and_evaluate_model,
)
from .security import (
    contains_unmasked_pii,
    file_sha256,
    hash_pii_email,
    mask_pii_spanish,
    rust_acceleration_status,
    safe_subpath,
    sanitize_csv_values_batch,
)
from .validator import validate_nlp_project

AUDIT_SCHEMA = """
CREATE TABLE IF NOT EXISTS nlp_pipeline_runs (
    run_id TEXT PRIMARY KEY,
    executed_utc TEXT NOT NULL,
    train_valid_count INTEGER NOT NULL,
    infer_valid_count INTEGER NOT NULL,
    duplicates_skipped INTEGER NOT NULL,
    quarantined_count INTEGER NOT NULL,
    pii_entities_masked INTEGER NOT NULL,
    macro_f1_pct REAL,
    accuracy_pct REAL,
    auto_routed_count INTEGER NOT NULL,
    manual_review_count INTEGER NOT NULL,
    model_sha256 TEXT NOT NULL,
    confidence_threshold REAL NOT NULL,
    min_class_margin REAL NOT NULL,
    status TEXT NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_nlp_runs_no_update
BEFORE UPDATE ON nlp_pipeline_runs
BEGIN
    SELECT RAISE(ABORT, 'nlp_pipeline_runs es inmutable (WORM audit)');
END;

CREATE TRIGGER IF NOT EXISTS trg_nlp_runs_no_delete
BEFORE DELETE ON nlp_pipeline_runs
BEGIN
    SELECT RAISE(ABORT, 'nlp_pipeline_runs es inmutable (WORM audit)');
END;
"""


@dataclass(frozen=True)
class NLPTriageRunReport:
    run_id: str
    executed_utc: str
    train_valid_count: int
    infer_valid_count: int
    duplicates_skipped: int
    quarantined_count: int
    pii_entities_masked: int
    metrics: ModelEvaluationMetrics
    auto_routed_count: int
    manual_review_count: int
    model_path: str
    manifest_path: str
    model_sha256: str
    predictions_csv: str
    manual_review_csv: str
    quarantine_csv: str
    evaluation_json: str
    audit_db_path: str
    rust_acceleration: dict[str, bool]

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def _write_sanitized_csv(path: Path, headers: list[str], rows: list[list[Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(headers)
        for row in rows:
            str_vals = ["" if v is None else str(v) for v in row]
            writer.writerow(sanitize_csv_values_batch(str_vals))
    return path


def _export_quarantine(quarantine_dir: Path, records: list[TicketQuarantineRecord]) -> tuple[Path, int]:
    """Deduplica registros de cuarentena y los exporta con sanitización CWE-1236."""
    dedup_rows: list[list[str]] = []
    seen: set[tuple[str, str, str]] = set()
    for rec in records:
        key = (rec.ticket_id, rec.error_reason, rec.redacted_payload)
        if key in seen:
            continue
        seen.add(key)
        dedup_rows.append([rec.ticket_id, rec.error_reason, rec.redacted_payload])

    q_path = safe_subpath(quarantine_dir, "tickets_quarantine.csv")
    _write_sanitized_csv(q_path, ["ticket_id", "error_reason", "redacted_payload"], dedup_rows)
    return q_path, len(dedup_rows)


def _export_predictions(
    export_dir: Path,
    predictions: list[TriagePrediction],
) -> tuple[Path, Path]:
    headers = [
        "ticket_id",
        "customer_email_sha256",
        "channel",
        "predicted_category",
        "confidence",
        "second_category",
        "class_margin",
        "priority",
        "routing_decision",
        "review_reason",
        "masked_text",
    ]

    def _to_row(p: TriagePrediction) -> list[Any]:
        return [
            p.ticket_id,
            p.customer_email_sha256,
            p.channel,
            p.predicted_category,
            f"{p.confidence:.4f}",
            p.second_category,
            f"{p.class_margin:.4f}",
            p.priority,
            p.routing_decision,
            p.review_reason,
            p.masked_text,
        ]

    all_rows = [_to_row(p) for p in predictions]
    manual_rows = [_to_row(p) for p in predictions if p.routing_decision == "manual_review"]

    pred_path = safe_subpath(export_dir, "triage_predictions.csv")
    manual_path = safe_subpath(export_dir, "manual_review_queue.csv")
    _write_sanitized_csv(pred_path, headers, all_rows)
    _write_sanitized_csv(manual_path, headers, manual_rows)
    return pred_path, manual_path


def _record_immutable_audit(
    audit_db_path: Path,
    *,
    run_id: str,
    executed_utc: str,
    train_valid: int,
    infer_valid: int,
    duplicates_skipped: int,
    quarantined_count: int,
    pii_entities_masked: int,
    metrics: ModelEvaluationMetrics,
    auto_routed_count: int,
    manual_review_count: int,
    model_sha256: str,
    confidence_threshold: float,
    min_class_margin: float,
) -> None:
    audit_db_path.parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(str(audit_db_path), timeout=30.0)) as conn:
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA busy_timeout = 10000;")
        conn.executescript(AUDIT_SCHEMA)
        conn.execute(
            """
            INSERT INTO nlp_pipeline_runs (
                run_id, executed_utc, train_valid_count, infer_valid_count,
                duplicates_skipped, quarantined_count, pii_entities_masked,
                macro_f1_pct, accuracy_pct, auto_routed_count, manual_review_count,
                model_sha256, confidence_threshold, min_class_margin, status
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                executed_utc,
                train_valid,
                infer_valid,
                duplicates_skipped,
                quarantined_count,
                pii_entities_masked,
                metrics.macro_f1_pct,
                metrics.accuracy_pct,
                auto_routed_count,
                manual_review_count,
                model_sha256,
                confidence_threshold,
                min_class_margin,
                "COMPLETED",
            ),
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")


def run_nlp_triage_pipeline(
    config: NLPTriageConfig,
    *,
    train_rows: list[dict[str, Any]] | None = None,
    infer_rows: list[dict[str, Any]] | None = None,
    train_size: int | None = None,
    infer_size: int | None = None,
    threshold: float | None = None,
    min_margin: float | None = None,
) -> NLPTriageRunReport:
    """Ejecuta el pipeline completo: ETL+PII Masking -> Entrenamiento -> SHA-256 Save/Reload -> Triage -> Auditoría."""
    log = get_logger("nlp_triage.pipeline")

    # Valida siempre overrides CLI a través de NLPTriageConfig.__post_init__ (CWE-20 / CWE-400)
    eff_cfg = dataclasses.replace(
        config,
        train_tickets_count=config.train_tickets_count if train_size is None else train_size,
        infer_tickets_count=config.infer_tickets_count if infer_size is None else infer_size,
        confidence_threshold=config.confidence_threshold if threshold is None else threshold,
        min_class_margin=config.min_class_margin if min_margin is None else min_margin,
    )

    raw_train = (
        train_rows
        if train_rows is not None
        else generate_spanish_tickets(
            eff_cfg.train_tickets_count,
            seed=eff_cfg.random_seed,
            labeled=True,
            ambiguous_rate=0.0,
            pii_rate=0.40,
            duplicate_rate=0.03,
            invalid_rate=0.02,
            id_prefix="TRN",
        )
    )
    raw_infer = (
        infer_rows
        if infer_rows is not None
        else generate_spanish_tickets(
            eff_cfg.infer_tickets_count,
            seed=eff_cfg.random_seed + 101,
            labeled=False,
            ambiguous_rate=0.14,
            pii_rate=0.40,
            duplicate_rate=0.04,
            invalid_rate=0.03,
            id_prefix="INF",
        )
    )

    train_etl = validate_and_mask_tickets(
        raw_train,
        require_label=True,
        max_input_tickets=eff_cfg.max_input_tickets,
        max_text_chars=eff_cfg.max_text_chars,
    )
    # Bloquea contaminación/fuga train->inferencia deduplicando también contra IDs y hashes del set de entrenamiento
    infer_etl = validate_and_mask_tickets(
        raw_infer,
        require_label=False,
        max_input_tickets=eff_cfg.max_input_tickets,
        max_text_chars=eff_cfg.max_text_chars,
        exclude_ids={t.ticket_id for t in train_etl.valid_tickets},
        exclude_hashes={t.content_sha256 for t in train_etl.valid_tickets},
    )

    all_quarantine = train_etl.quarantine + infer_etl.quarantine
    q_path, unique_q_count = _export_quarantine(eff_cfg.quarantine_dir, all_quarantine)

    model, metrics = train_and_evaluate_model(train_etl.valid_tickets, eff_cfg)
    model_path, manifest_path = save_verified_model(
        model, eff_cfg.model_dir, metrics, cloud_artifact_uri=eff_cfg.model_cloud_uri
    )
    model_digest = file_sha256(model_path)

    # Round-trip verificado con SHA-256 antes de inferir (garantiza que la carga productiva CWE-502 funcione)
    verified_model = load_verified_model(eff_cfg.model_dir, filename=model_path.name)
    predictions = predict_and_triage(
        verified_model,
        infer_etl.valid_tickets,
        confidence_threshold=eff_cfg.confidence_threshold,
        min_class_margin=eff_cfg.min_class_margin,
    )

    # Guardia de defensa en profundidad: ninguna predicción exportada puede contener PII sin enmascarar
    for pred in predictions:
        if contains_unmasked_pii(pred.masked_text):
            raise RuntimeError(f"Fuga de PII detectada en salida de inferencia para {pred.ticket_id}.")

    pred_csv, manual_csv = _export_predictions(eff_cfg.export_dir, predictions)
    auto_count = sum(1 for p in predictions if p.routing_decision == "auto_routed")
    manual_count = sum(1 for p in predictions if p.routing_decision == "manual_review")

    eval_path = safe_subpath(eff_cfg.export_dir, "model_evaluation.json")
    eval_path.parent.mkdir(parents=True, exist_ok=True)
    eval_path.write_text(json.dumps(asdict(metrics), indent=2, ensure_ascii=False), encoding="utf-8")

    run_id = f"nlp-{uuid.uuid4().hex[:12]}"
    executed_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    total_dups = train_etl.duplicates_skipped + infer_etl.duplicates_skipped
    total_pii = train_etl.total_pii_masked + infer_etl.total_pii_masked

    _record_immutable_audit(
        eff_cfg.audit_db_path,
        run_id=run_id,
        executed_utc=executed_utc,
        train_valid=len(train_etl.valid_tickets),
        infer_valid=len(infer_etl.valid_tickets),
        duplicates_skipped=total_dups,
        quarantined_count=unique_q_count,
        pii_entities_masked=total_pii,
        metrics=metrics,
        auto_routed_count=auto_count,
        manual_review_count=manual_count,
        model_sha256=model_digest,
        confidence_threshold=eff_cfg.confidence_threshold,
        min_class_margin=eff_cfg.min_class_margin,
    )

    f1_label = (
        f"{metrics.macro_f1_pct:.2f}%"
        if metrics.macro_f1_pct is not None
        else f"N/A ({metrics.evaluation_status})"
    )
    log.info(
        "Run %s completado | Macro-F1=%s | Auto-routed=%d | Manual-review=%d | PII masked=%d | Dups=%d",
        run_id,
        f1_label,
        auto_count,
        manual_count,
        total_pii,
        total_dups,
    )

    return NLPTriageRunReport(
        run_id=run_id,
        executed_utc=executed_utc,
        train_valid_count=len(train_etl.valid_tickets),
        infer_valid_count=len(infer_etl.valid_tickets),
        duplicates_skipped=total_dups,
        quarantined_count=unique_q_count,
        pii_entities_masked=total_pii,
        metrics=metrics,
        auto_routed_count=auto_count,
        manual_review_count=manual_count,
        model_path=str(model_path),
        manifest_path=str(manifest_path),
        model_sha256=model_digest,
        predictions_csv=str(pred_csv),
        manual_review_csv=str(manual_csv),
        quarantine_csv=str(q_path),
        evaluation_json=str(eval_path),
        audit_db_path=str(eff_cfg.audit_db_path),
        rust_acceleration=rust_acceleration_status(),
    )


def predict_single_text(
    config: NLPTriageConfig,
    text: str,
    *,
    threshold: float | None = None,
    min_margin: float | None = None,
) -> TriagePrediction:
    """Clasifica un texto ad-hoc aplicando enmascaramiento PII previo y verificación SHA-256 del modelo."""
    eff_cfg = dataclasses.replace(
        config,
        confidence_threshold=config.confidence_threshold if threshold is None else threshold,
        min_class_margin=config.min_class_margin if min_margin is None else min_margin,
    )
    cleaned = text.strip()
    if not (5 <= len(cleaned) <= eff_cfg.max_text_chars):
        raise ValueError(f"Texto fuera de rango [5, {eff_cfg.max_text_chars}] caracteres.")
    if cleaned[0] in ("=", "+", "-", "@"):
        raise ValueError("Texto rechazado por prefijo de fórmula peligroso (CWE-1236).")

    masked_text, pii_hits = mask_pii_spanish(cleaned)
    now_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    ticket = CleanTicket(
        ticket_id="TKT-ADHOC-00001",
        customer_email_sha256=hash_pii_email("adhoc@soporte-nlp.example"),
        channel="web_portal",
        masked_subject="Consulta CLI",
        masked_body=masked_text,
        masked_text=masked_text,
        created_utc=now_utc,
        pii_entities_masked=pii_hits,
        content_sha256="",
        label=None,
    )
    model = load_verified_model(eff_cfg.model_dir)
    return predict_and_triage(
        model,
        [ticket],
        confidence_threshold=eff_cfg.confidence_threshold,
        min_class_margin=eff_cfg.min_class_margin,
    )[0]


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="nlp-ticket-triage",
        description="Clasificación y triage NLP en español para tickets de soporte con gobernanza PII y CWE-502.",
    )
    p.add_argument("--validate-nlp", action="store_true", help="Ejecuta auditoría estática (10 checks) y sale.")
    p.add_argument("--train-size", type=int, default=None, help="Cantidad de tickets de entrenamiento sintéticos.")
    p.add_argument("--infer-size", type=int, default=None, help="Cantidad de tickets de inferencia sintéticos.")
    p.add_argument("--threshold", type=float, default=None, help="Umbral mínimo de confianza [0.25, 0.99].")
    p.add_argument("--min-margin", type=float, default=None, help="Margen mínimo top1-top2 [0.0, 0.80].")
    p.add_argument("--predict", type=str, default=None, help="Clasifica un texto en español usando el modelo verificado.")
    p.add_argument("--json-summary", action="store_true", help="Emite salida estructurada en formato JSON.")
    return p


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    cfg = load_config()

    if args.validate_nlp:
        checks = validate_nlp_project(cfg.project_root)
        passed = sum(1 for c in checks if c.passed)
        if args.json_summary:
            print(
                json.dumps(
                    {
                        "passed": passed,
                        "total": len(checks),
                        "checks": [asdict(c) for c in checks],
                    },
                    indent=2,
                    ensure_ascii=False,
                )
            )
        else:
            for c in checks:
                mark = "PASS" if c.passed else "FAIL"
                print(f"[{mark}] {c.name}: {c.detail}")
            print(f"Resumen validación NLP: {passed}/{len(checks)} checks aprobados.")
        return 0 if passed == len(checks) else 1

    try:
        if args.predict is not None:
            if args.train_size is not None or args.infer_size is not None:
                run_nlp_triage_pipeline(
                    cfg,
                    train_size=args.train_size,
                    infer_size=args.infer_size,
                    threshold=args.threshold,
                    min_margin=args.min_margin,
                )
            pred = predict_single_text(
                cfg,
                args.predict,
                threshold=args.threshold,
                min_margin=args.min_margin,
            )
            if args.json_summary:
                print(json.dumps(asdict(pred), indent=2, ensure_ascii=False))
            else:
                print(
                    f"Categoría={pred.predicted_category} | Confianza={pred.confidence:.2%} | "
                    f"Margen={pred.class_margin:.2%} | Prioridad={pred.priority} | "
                    f"Decisión={pred.routing_decision} ({pred.review_reason})"
                )
            return 0

        report = run_nlp_triage_pipeline(
            cfg,
            train_size=args.train_size,
            infer_size=args.infer_size,
            threshold=args.threshold,
            min_margin=args.min_margin,
        )
        if args.json_summary:
            print(json.dumps(report.to_dict(), indent=2, ensure_ascii=False))
        else:
            f1_str = (
                f"{report.metrics.macro_f1_pct:.2f}%"
                if report.metrics.macro_f1_pct is not None
                else f"N/A ({report.metrics.evaluation_status})"
            )
            print(
                f"Run {report.run_id} OK | Macro-F1={f1_str} | "
                f"Auto-routed={report.auto_routed_count} | Manual-review={report.manual_review_count} | "
                f"PII masked={report.pii_entities_masked} | SHA-256={report.model_sha256[:16]}..."
            )
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
