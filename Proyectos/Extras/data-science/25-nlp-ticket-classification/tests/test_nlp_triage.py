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


def test_none_coercion_accent_duplicates_and_cross_split_leakage_guard(tmp_path: Path) -> None:
    from nlp_triage.dataset import validate_and_mask_tickets

    rows = [
        {
            "ticket_id": "TKT-NULL-0001",
            "customer_email": "a@soporte-nlp.example",
            "channel": "email",
            "subject": None,
            "body": "Cobro duplicado en tarjeta de crédito mensual",
            "created_utc": "2026-03-01T00:00:00Z",
            "label": "facturacion_pagos",
        },
        {
            "ticket_id": "TKT-ACC-0001",
            "customer_email": "b@soporte-nlp.example",
            "channel": "email",
            "subject": "Facturación doble en tarjeta",
            "body": "Me cobraron dos veces la cuota mensual y necesito reintegro",
            "created_utc": "2026-03-01T00:05:00Z",
            "label": "facturacion_pagos",
        },
        {
            "ticket_id": "TKT-ACC-0002",
            "customer_email": "c@soporte-nlp.example",
            "channel": "web_portal",
            "subject": "Facturacion doble en tarjeta",
            "body": "Me cobraron dos veces la cuota mensual y necesito reintegro",
            "created_utc": "2026-03-01T00:06:00Z",
            "label": "facturacion_pagos",
        },
    ]
    res = validate_and_mask_tickets(rows, require_label=True)
    assert len(res.valid_tickets) == 1
    assert res.valid_tickets[0].ticket_id == "TKT-ACC-0001"
    assert res.duplicates_skipped == 1
    assert len(res.quarantine) == 1

    # Contaminación train -> inferencia debe ser bloqueada automáticamente
    cfg = _make_cfg(tmp_path)
    train_rows = generate_spanish_tickets(160, seed=7, labeled=True, duplicate_rate=0.0, invalid_rate=0.0, id_prefix="TRN")
    leaked_from_train = [dict(train_rows[0]), dict(train_rows[1], ticket_id="TKT-LEAK-NEW01")]
    for row in leaked_from_train:
        row.pop("label", None)
    fresh_infer = generate_spanish_tickets(10, seed=88, labeled=False, duplicate_rate=0.0, invalid_rate=0.0, id_prefix="INF")
    report = run_nlp_triage_pipeline(cfg, train_rows=train_rows, infer_rows=leaked_from_train + fresh_infer)
    assert report.infer_valid_count == len(fresh_infer)
    assert report.duplicates_skipped >= 2


def test_small_imbalanced_dataset_adapts_calibration_cv_without_crash(tmp_path: Path) -> None:
    import pytest
    from nlp_triage.dataset import validate_and_mask_tickets
    from nlp_triage.nlp_model import train_and_evaluate_model

    cfg = _make_cfg(tmp_path, test_split_ratio=0.25)
    # 3 muestras en una clase minoritaria -> 2 en y_train (antes crasheaba CalibratedClassifierCV(cv=3))
    base_rows = generate_spanish_tickets(100, seed=11, labeled=True, duplicate_rate=0.0, invalid_rate=0.0)
    by_cat: dict[str, list[dict]] = {}
    for r in base_rows:
        by_cat.setdefault(r["label"], []).append(r)
    small_rows = by_cat["facturacion_pagos"][:12] + by_cat["soporte_tecnico"][:12] + by_cat["acceso_seguridad"][:3]
    etl = validate_and_mask_tickets(small_rows, require_label=True)
    model, metrics = train_and_evaluate_model(etl.valid_tickets, cfg)
    assert metrics.train_samples >= 20
    assert metrics.pii_leaked_in_vocab == 0
    assert len(model.classes_) == 3

    # Una sola clase debe lanzar ValueError claro
    one_class = validate_and_mask_tickets(
        generate_spanish_tickets(30, seed=12, labeled=True, duplicate_rate=0.0, invalid_rate=0.0)[:30],
        require_label=True,
    )
    single_lbl = [
        type(t)(**{**t.__dict__, "label": "facturacion_pagos"}) for t in one_class.valid_tickets
    ]
    with pytest.raises(ValueError, match="al menos 2 clases"):
        train_and_evaluate_model(single_lbl, cfg)


def test_nlp_colloquial_spanish_generalization_and_stress(tmp_path: Path) -> None:
    from nlp_triage.dataset import CleanTicket, validate_and_mask_tickets
    from nlp_triage.nlp_model import predict_and_triage, train_and_evaluate_model
    from nlp_triage.security import mask_pii_spanish

    cfg = _make_cfg(tmp_path, train_tickets_count=1200, infer_tickets_count=400)
    raw_tr = generate_spanish_tickets(1200, seed=42, labeled=True, pii_rate=0.45, duplicate_rate=0.05, invalid_rate=0.03)
    tr_etl = validate_and_mask_tickets(raw_tr, require_label=True)
    model, metrics = train_and_evaluate_model(tr_etl.valid_tickets, cfg)
    assert metrics.macro_f1_pct >= 95.0
    assert metrics.unseen_benchmark_accuracy_pct == 100.0
    assert metrics.pii_leaked_in_vocab == 0

    colloquial_cases = [
        ("facturacion_pagos", "COBRO DOBLE EN MI TARJETA!! QUIERO REINTEGRO URGENTE"),
        ("soporte_tecnico", "pagina caida en produccion error 502 no carga nada"),
        ("acceso_seguridad", "olvide mi contrasena y el link para restablecer expiro"),
        ("logistica_envios", "mi pedido lleva 6 dias demorado en el deposito sin despachar"),
        ("cuenta_plan", "Quiero dar de baja la suscripcion para que no se renueve el mes que viene"),
    ]
    tickets = []
    for i, (exp, txt) in enumerate(colloquial_cases, 1):
        masked, hits = mask_pii_spanish(txt)
        tickets.append(
            CleanTicket(
                ticket_id=f"TKT-COLLOQ-{i:03d}",
                customer_email_sha256="0" * 64,
                channel="chat",
                masked_subject="Colloquial",
                masked_body=masked,
                masked_text=masked,
                created_utc="2026-03-01T00:00:00Z",
                pii_entities_masked=hits,
                content_sha256=f"colloq-{i}",
                label=exp,
            )
        )
    preds = predict_and_triage(model, tickets, confidence_threshold=cfg.confidence_threshold, min_class_margin=cfg.min_class_margin)
    for (exp, _), pred in zip(colloquial_cases, preds):
        assert pred.predicted_category == exp
        assert pred.routing_decision == "auto_routed"


def test_honest_evaluation_metrics_zero_auto_routed_and_json_model_parity(tmp_path: Path) -> None:
    import numpy as np
    from nlp_triage.dataset import validate_and_mask_tickets
    from nlp_triage.nlp_model import load_verified_model, save_verified_model, train_and_evaluate_model

    # 1. Con umbral inalcanzable (0.99 y margen 0.80 -> auto_routed=0), auto_routed_accuracy_pct DEBE ser 0.0 (nunca 100.0)
    cfg_strict = _make_cfg(tmp_path / "strict", confidence_threshold=0.99, min_class_margin=0.80)
    raw_tr = generate_spanish_tickets(200, seed=42, labeled=True, duplicate_rate=0.0, invalid_rate=0.0)
    etl = validate_and_mask_tickets(raw_tr, require_label=True)
    sk_model, metrics = train_and_evaluate_model(etl.valid_tickets, cfg_strict)
    assert metrics.evaluation_split_mode == "group_stratified"
    assert metrics.holdout_leakage_overlap_count == 0
    if metrics.auto_routed_test_pct == 0.0:
        assert metrics.auto_routed_accuracy_pct == 0.0

    # 2. Paridad numérica exacta (<1e-6) entre sklearn Pipeline y SafeJSONNLPClassifier sin pickle
    save_verified_model(sk_model, cfg_strict.model_dir, metrics)
    safe_model = load_verified_model(cfg_strict.model_dir)
    probe_texts = [
        "Cobro duplicado en tarjeta de crédito y reembolso urgente",
        "Error 500 en servidor de producción y timeout en API",
        "Bloqueo de 2FA y sospecha de intrusión en mi cuenta",
    ]
    sk_probs = sk_model.predict_proba(probe_texts)
    safe_probs = safe_model.predict_proba(probe_texts)
    assert list(safe_model.classes_) == [str(c) for c in sk_model.classes_]
    assert float(np.max(np.abs(sk_probs - safe_probs))) < 1e-6


def test_group_stratified_split_zero_leakage_when_subjects_shared_across_classes(tmp_path: Path) -> None:
    import pytest
    from nlp_triage.dataset import CleanTicket
    from nlp_triage.nlp_model import (
        _stratified_group_split,
        _stratified_group_split_tickets,
        _ticket_group_key,
        normalize_spanish_nlp_text,
        train_and_evaluate_model,
    )

    shared_subjects = [
        "Incidencia general de servicio alfa",
        "Consulta operativa plataforma beta",
        "Reporte urgente modulo gamma",
        "Actualizacion pendiente cuenta delta",
        "Solicitud revision proceso epsilon",
    ]
    two_classes = ("facturacion_pagos", "soporte_tecnico")

    # 1. Caso mínimo: 5 asuntos compartidos entre 2 clases (10 tickets, seed=0)
    compact_tickets: list[CleanTicket] = []
    idx = 0
    for subj in shared_subjects:
        for lbl in two_classes:
            idx += 1
            body = (
                "Reembolso de factura duplicada en tarjeta"
                if lbl == "facturacion_pagos"
                else "Error 500 timeout servidor produccion"
            )
            masked_text = f"{subj}. {body}"
            compact_tickets.append(
                CleanTicket(
                    ticket_id=f"TKT-SH-{idx:03d}",
                    customer_email_sha256="0" * 64,
                    channel="email",
                    masked_subject=subj,
                    masked_body=body,
                    masked_text=masked_text,
                    created_utc="2026-03-01T00:00:00Z",
                    pii_entities_masked=0,
                    content_sha256=f"sha-compact-{idx}",
                    label=lbl,
                )
            )

    train_tk, test_tk, split_mode = _stratified_group_split_tickets(compact_tickets, test_ratio=0.20, seed=0)
    assert split_mode == "group_stratified"
    assert len(train_tk) > 0
    assert len(test_tk) > 0
    train_groups = {_ticket_group_key(t) for t in train_tk}
    test_groups = {_ticket_group_key(t) for t in test_tk}
    assert train_groups & test_groups == set()

    # Verificar también wrapper _stratified_group_split con textos compartidos exactos
    x_tr, x_te, y_tr, y_te, mode_wrap = _stratified_group_split(compact_tickets, test_ratio=0.20, seed=0)
    assert mode_wrap == "group_stratified"
    assert x_tr and x_te and y_tr and y_te
    assert {normalize_spanish_nlp_text(t) for t in x_tr} & {normalize_spanish_nlp_text(t) for t in x_te} == set()

    # 2. Caso completo de entrenamiento (30 tickets >= 25, 5 asuntos compartidos entre 2 clases, seed=0)
    full_tickets: list[CleanTicket] = []
    idx = 0
    for subj in shared_subjects:
        for lbl in two_classes:
            for variant in range(3):
                idx += 1
                body = (
                    f"Reembolso de factura duplicada en tarjeta variante {variant}"
                    if lbl == "facturacion_pagos"
                    else f"Error 500 timeout servidor produccion variante {variant}"
                )
                full_tickets.append(
                    CleanTicket(
                        ticket_id=f"TKT-SHF-{idx:03d}",
                        customer_email_sha256="0" * 64,
                        channel="web_portal",
                        masked_subject=subj,
                        masked_body=body,
                        masked_text=f"{subj}. {body}",
                        created_utc="2026-03-01T00:00:00Z",
                        pii_entities_masked=0,
                        content_sha256=f"sha-full-{idx}",
                        label=lbl,
                    )
                )

    cfg = _make_cfg(tmp_path, random_seed=0, test_split_ratio=0.20)
    model, metrics = train_and_evaluate_model(full_tickets, cfg)
    assert metrics.evaluation_split_mode == "group_stratified"
    assert metrics.holdout_leakage_overlap_count == 0
    assert metrics.train_samples > 0
    assert metrics.test_samples > 0
    assert len(model.classes_) == 2

    # 3. Verificar que el guardián de fuga rechaza explícitamente un split contaminado antes de entrenar
    from nlp_triage import nlp_model as nlp_model_mod

    orig_splitter = nlp_model_mod._stratified_group_split_tickets
    try:
        nlp_model_mod._stratified_group_split_tickets = (
            lambda tks, test_ratio, seed: (tks[:-2], tks[-4:], "group_stratified")
        )
        with pytest.raises(RuntimeError, match="Fuga de datos detectada"):
            train_and_evaluate_model(full_tickets, cfg)
    finally:
        nlp_model_mod._stratified_group_split_tickets = orig_splitter


def test_inseparable_groups_reports_no_independent_evaluation_without_leaked_metrics(tmp_path: Path) -> None:
    """Cuando todos los tickets comparten el mismo grupo normalizado, no se reportan métricas holdout filtradas."""
    from nlp_triage.dataset import CleanTicket
    from nlp_triage.nlp_model import save_verified_model, train_and_evaluate_model

    shared_subject = "Consulta general de soporte plataforma"
    shared_body = "Solicito revision operativa del ticket pendiente en plataforma corporativa"
    shared_text = f"{shared_subject}. {shared_body}"

    tickets: list[CleanTicket] = []
    for idx in range(30):
        lbl = "facturacion_pagos" if idx % 2 == 0 else "soporte_tecnico"
        tickets.append(
            CleanTicket(
                ticket_id=f"TKT-INSEP-{idx + 1:03d}",
                customer_email_sha256="0" * 64,
                channel="email",
                masked_subject=shared_subject,
                masked_body=shared_body,
                masked_text=shared_text,
                created_utc="2026-03-01T00:00:00Z",
                pii_entities_masked=0,
                content_sha256=f"sha-insep-{idx + 1}",
                label=lbl,
            )
        )

    cfg = _make_cfg(tmp_path, random_seed=42, test_split_ratio=0.20)
    model, metrics = train_and_evaluate_model(tickets, cfg)

    assert len(model.classes_) == 2
    assert metrics.independent_evaluation is False
    assert metrics.evaluation_status == "NO_INDEPENDENT_EVALUATION_INSEPARABLE_GROUPS"
    assert metrics.evaluation_split_mode == "inseparable_groups"
    assert metrics.test_samples == 0
    assert metrics.train_samples == 30
    assert metrics.holdout_leakage_overlap_count == 0
    assert metrics.macro_f1_pct is None
    assert metrics.accuracy_pct is None
    assert metrics.auto_routed_test_pct is None
    assert metrics.auto_routed_accuracy_pct is None
    assert metrics.manual_review_test_pct is None
    assert metrics.per_class_f1 == {}

    # Verificar que el manifiesto JSON y la serialización soportan métricas holdout None sin fallos
    _m_path, manifest_path = save_verified_model(model, cfg.model_dir, metrics)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["independent_evaluation"] is False
    assert manifest["evaluation_status"] == "NO_INDEPENDENT_EVALUATION_INSEPARABLE_GROUPS"
    assert manifest["macro_f1_pct"] is None

