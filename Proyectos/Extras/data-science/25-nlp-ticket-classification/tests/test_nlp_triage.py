"""Pruebas E2E, métricas NLP, compuerta Human-in-the-Loop, validación estática y CLI."""

from __future__ import annotations

import csv
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from nlp_triage.config import NLPTriageConfig, PROJECT_ROOT
from nlp_triage.dataset import generate_spanish_tickets
from nlp_triage.pipeline import main, predict_single_text, run_nlp_triage_pipeline
from nlp_triage.security import contains_unmasked_pii
from nlp_triage.validator import validate_nlp_project


def _make_cfg(tmp_path: Path, **overrides: object) -> NLPTriageConfig:
    base = dict(
        train_tickets_count=250,
        infer_tickets_count=80,
        test_split_ratio=0.20,
        confidence_threshold=0.62,
        min_class_margin=0.15,
        random_seed=42,
        max_input_tickets=50_000,
        max_text_chars=4000,
        model_dir=tmp_path / "models",
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "warehouse" / "nlp_triage_audit.db",
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return NLPTriageConfig(**base)  # type: ignore[arg-type]


def test_end_to_end_pipeline_metrics_triage_and_exports(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    report = run_nlp_triage_pipeline(cfg)

    assert report.metrics.macro_f1_pct >= 90.0
    assert report.metrics.unseen_benchmark_accuracy_pct == 100.0
    assert report.metrics.unseen_benchmark_auto_routed_pct >= 90.0
    assert report.metrics.auto_routed_accuracy_pct >= 95.0
    assert report.metrics.pii_leaked_in_vocab == 0
    assert report.pii_entities_masked > 0
    assert report.duplicates_skipped > 0
    assert report.quarantined_count > 0
    assert report.auto_routed_count > 0
    assert report.manual_review_count > 0
    assert len(report.model_sha256) == 64

    pred_csv = Path(report.predictions_csv)
    manual_csv = Path(report.manual_review_csv)
    quarantine_csv = Path(report.quarantine_csv)
    eval_json = Path(report.evaluation_json)

    assert pred_csv.exists()
    assert manual_csv.exists()
    assert quarantine_csv.exists()
    assert eval_json.exists()

    # Cero PII sin enmascarar en todos los CSV exportados
    for csv_file in (pred_csv, manual_csv, quarantine_csv):
        with csv_file.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.reader(fh)
            next(reader, None)
            for row in reader:
                joined = " ".join(row)
                assert not contains_unmasked_pii(joined), f"PII sin enmascarar en {csv_file.name}: {joined}"

    # Verificar consistencia del conteo de manual_review_queue.csv
    with manual_csv.open("r", encoding="utf-8", newline="") as fh:
        manual_rows = list(csv.DictReader(fh))
    assert len(manual_rows) == report.manual_review_count
    assert all(r["routing_decision"] == "manual_review" for r in manual_rows)

    eval_data = json.loads(eval_json.read_text(encoding="utf-8"))
    assert eval_data["macro_f1_pct"] == report.metrics.macro_f1_pct


def test_predict_single_text_auto_and_ambiguous_with_pii_masking(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_nlp_triage_pipeline(cfg)

    pan = "-".join(["4111", "1111", "1111", "1111"])
    clear_ticket = (
        f"Cobro duplicado en mi tarjeta {pan}, necesito reembolso urgente y nota de credito. "
        "Mi correo es maria.perez@soporte-nlp.example y DNI 31.222.333."
    )
    pred = predict_single_text(cfg, clear_ticket)
    assert pred.predicted_category == "facturacion_pagos"
    assert pred.routing_decision == "auto_routed"
    assert not contains_unmasked_pii(pred.masked_text)
    assert "[MASKED_PAN]" in pred.masked_text
    assert "[MASKED_EMAIL]" in pred.masked_text
    assert "[MASKED_ID]" in pred.masked_text

    vague_ticket = "Hola, necesito ayuda con un tema pendiente que consulte ayer por favor."
    pred_vague = predict_single_text(cfg, vague_ticket)
    assert pred_vague.routing_decision == "manual_review"
    assert "low_confidence" in pred_vague.review_reason or "low_margin" in pred_vague.review_reason


def test_predict_single_text_priority_escalation(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_nlp_triage_pipeline(cfg)

    sec_ticket = (
        "Alerta de phishing e intrusión sospechosa en mi cuenta corporativa; "
        "bloquear 2FA y revocar sesiones urgente."
    )
    pred = predict_single_text(cfg, sec_ticket)
    assert pred.predicted_category == "acceso_seguridad"
    assert pred.priority == "critical"

    # Regresión acentos español en prioridad: "caída en producción" y "caja dañada"
    prod_ticket = "Tenemos una caída total del servicio en producción desde el último despliegue."
    pred_prod = predict_single_text(cfg, prod_ticket)
    assert pred_prod.predicted_category == "soporte_tecnico"
    assert pred_prod.priority == "critical"

    damaged_ticket = "El correo entregó mi paquete con la caja dañada y rota, falta un producto."
    pred_dmg = predict_single_text(cfg, damaged_ticket)
    assert pred_dmg.predicted_category == "logistica_envios"
    assert pred_dmg.priority == "high"


def test_empty_infer_batch_and_double_run_audit_append(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    train_rows = generate_spanish_tickets(150, seed=7, labeled=True, invalid_rate=0.0, duplicate_rate=0.0)

    r1 = run_nlp_triage_pipeline(cfg, train_rows=train_rows, infer_rows=[])
    assert r1.infer_valid_count == 0
    assert r1.auto_routed_count == 0
    assert r1.manual_review_count == 0

    r2 = run_nlp_triage_pipeline(cfg, train_rows=train_rows, infer_rows=[])
    assert r1.run_id != r2.run_id

    with closing(sqlite3.connect(str(cfg.audit_db_path))) as conn:
        count = conn.execute("SELECT COUNT(*) FROM nlp_pipeline_runs").fetchone()[0]
    assert count == 2


def test_validate_nlp_project_all_ten_checks_pass() -> None:
    checks = validate_nlp_project(PROJECT_ROOT)
    assert len(checks) == 10
    failed = [c for c in checks if not c.passed]
    assert not failed, f"Checks fallidos: {failed}"


def test_cli_validate_train_and_predict_json_summary(tmp_path: Path, monkeypatch, capsys) -> None:
    monkeypatch.setenv("MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setenv("EXPORT_DIR", str(tmp_path / "exports"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "quarantine"))
    monkeypatch.setenv("AUDIT_DB_PATH", str(tmp_path / "warehouse" / "audit.db"))

    rc_val = main(["--validate-nlp", "--json-summary"])
    assert rc_val == 0
    val_out = json.loads(capsys.readouterr().out)
    assert val_out["passed"] == 10
    assert val_out["total"] == 10

    rc_run = main(["--train-size", "200", "--infer-size", "50", "--json-summary"])
    assert rc_run == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["metrics"]["macro_f1_pct"] >= 90.0

    rc_pred = main(
        [
            "--predict",
            "Mi envio lleva cinco dias detenido en el centro de distribucion sin movimiento en el correo.",
            "--json-summary",
        ]
    )
    assert rc_pred == 0
    pred_out = json.loads(capsys.readouterr().out)
    assert pred_out["predicted_category"] == "logistica_envios"
    assert pred_out["routing_decision"] == "auto_routed"
