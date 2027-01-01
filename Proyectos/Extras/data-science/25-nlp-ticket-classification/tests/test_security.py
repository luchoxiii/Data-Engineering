"""Pruebas de seguridad OWASP (PII, CWE-502, CWE-1236, CWE-22, CWE-20), auditoría WORM y paridad Rust."""

from __future__ import annotations

import csv
import logging
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest

from nlp_triage import security
from nlp_triage.config import NLPTriageConfig, PROJECT_ROOT
from nlp_triage.dataset import validate_and_mask_tickets
from nlp_triage.logger import get_logger
from nlp_triage.nlp_model import load_verified_model
from nlp_triage.pipeline import main, run_nlp_triage_pipeline


def _make_cfg(tmp_path: Path, **overrides: object) -> NLPTriageConfig:
    base = dict(
        train_tickets_count=150,
        infer_tickets_count=40,
        test_split_ratio=0.20,
        confidence_threshold=0.62,
        min_class_margin=0.15,
        random_seed=42,
        max_input_tickets=10_000,
        max_text_chars=4000,
        model_dir=tmp_path / "models",
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "warehouse" / "audit.db",
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return NLPTriageConfig(**base)  # type: ignore[arg-type]


def test_mask_pii_spanish_covers_all_entities() -> None:
    pan_valid = "-".join(["4111", "1111", "1111", "1111"])
    non_luhn_order = "1234567890123456"  # Luhn inválido -> no es tarjeta
    fake_secret = "_".join(["sk", "live", "AbCdEfGh1234567890"])
    raw = (
        f"Contacto: ana.lopez@soporte-nlp.example, tel +54 9 11 4555-8899, "
        f"D.N.I. 32.456.789, CUIT 20-32456789-4, tarjeta {pan_valid}, "
        f"Bearer {fake_secret}, orden #{non_luhn_order}."
    )
    cleaned, hits = security.mask_pii_spanish(raw)
    assert hits >= 5
    assert "[MASKED_EMAIL]" in cleaned
    assert "[MASKED_PHONE]" in cleaned
    assert "[MASKED_ID]" in cleaned
    assert "[MASKED_PAN]" in cleaned
    assert "[MASKED_SECRET]" in cleaned
    assert non_luhn_order in cleaned
    assert not security.contains_unmasked_pii(cleaned)

    # Regresión: un hash SHA-256 hexadecimal con 12+ dígitos contiguos no debe falsamente detectarse como teléfono
    sha_hex = "23e06ab4d713c28fd5618fd1ec53150331a145fed441014259933f7ced372dee"
    assert not security.contains_unmasked_pii(f"hash={sha_hex}")
    cleaned_hex, hex_hits = security.mask_pii_spanish(f"hash={sha_hex}")
    assert hex_hits == 0
    assert sha_hex in cleaned_hex


def test_model_sha256_integrity_blocks_tampered_joblib_cwe502(tmp_path: Path, monkeypatch) -> None:
    cfg = _make_cfg(tmp_path)
    report = run_nlp_triage_pipeline(cfg)
    model_path = Path(report.model_path)
    assert model_path.suffix == ".json"

    # Carga normal pasa y es SafeJSONNLPClassifier (cero pickle/joblib)
    loaded = load_verified_model(cfg.model_dir)
    assert loaded is not None

    # Rechaza explícitamente cualquier archivo .joblib/.pkl (CWE-502)
    fake_pkl = cfg.model_dir / "evil.joblib"
    fake_pkl.write_bytes(b"\x80\x04\x95malicious_pickle")
    with pytest.raises(RuntimeError, match="CWE-502"):
        load_verified_model(cfg.model_dir, filename="evil.joblib")

    # Alterar 1 byte del artefacto JSON debe bloquear la carga (OWASP A08 / CWE-502)
    raw_bytes = bytearray(model_path.read_bytes())
    raw_bytes[-1] ^= 0xFF
    model_path.write_bytes(bytes(raw_bytes))

    with pytest.raises(RuntimeError, match="CWE-502"):
        load_verified_model(cfg.model_dir)

    # Firma HMAC-SHA256 con NLP_MODEL_SIGNING_KEY detecta manipulación simultánea de modelo + manifiesto
    monkeypatch.setenv("NLP_MODEL_SIGNING_KEY", "super_secret_hmac_key_for_test_01")
    report_signed = run_nlp_triage_pipeline(_make_cfg(tmp_path / "signed"))
    assert load_verified_model(tmp_path / "signed" / "models") is not None
    # Atacante reemplaza artefacto y actualiza SHA-256 pero no tiene la clave HMAC -> bloqueado
    signed_model = Path(report_signed.model_path)
    signed_manifest = Path(report_signed.manifest_path)
    signed_model.write_text('{"format":"nlp_triage_safe_json_v1"}', encoding="utf-8")
    import json as _json

    m_obj = _json.loads(signed_manifest.read_text(encoding="utf-8"))
    m_obj["sha256"] = security.file_sha256(signed_model)
    signed_manifest.write_text(_json.dumps(m_obj), encoding="utf-8")
    with pytest.raises(RuntimeError, match="HMAC-SHA256"):
        load_verified_model(tmp_path / "signed" / "models")

    # Manifiesto faltante también bloquea
    Path(report.manifest_path).unlink()
    with pytest.raises(FileNotFoundError):
        load_verified_model(cfg.model_dir)


@pytest.mark.parametrize(
    ("raw", "must_prefix"),
    [
        ("=CMD|' /C calc'!A0", True),
        ("+1+1", True),
        ("-2+3", True),
        ("@SUM(A1:A2)", True),
        ("\t=1+1", True),
        ("  =HYPERLINK(\"http://bad.example\")", True),
        ("-42.5", False),
        ("Texto normal de ticket", False),
    ],
)
def test_csv_formula_injection_sanitization_cwe1236(raw: str, must_prefix: bool) -> None:
    out = security.sanitize_csv_value(raw)
    if must_prefix:
        assert out == "'" + raw
    else:
        assert out == raw


def test_etl_rejects_formula_prefixes_and_deduplicates_id_content_and_quarantine(tmp_path: Path) -> None:
    rows = [
        {
            "ticket_id": "TKT-SEC-0001",
            "customer_email": "a@soporte-nlp.example",
            "channel": "email",
            "subject": "Error de cobro mensual",
            "body": "Necesito nota de credito por cargo duplicado en la factura.",
            "created_utc": "2026-02-01T10:00:00Z",
            "label": "facturacion_pagos",
        },
        # Duplicado por ticket_id
        {
            "ticket_id": "TKT-SEC-0001",
            "customer_email": "a@soporte-nlp.example",
            "channel": "email",
            "subject": "Otro asunto distinto",
            "body": "Otro cuerpo completamente distinto pero mismo ticket_id.",
            "created_utc": "2026-02-01T10:01:00Z",
            "label": "facturacion_pagos",
        },
        # Duplicado por content_sha256 (distinto ticket_id, mismo contenido normalizado)
        {
            "ticket_id": "TKT-SEC-0002",
            "customer_email": "b@soporte-nlp.example",
            "channel": "chat",
            "subject": "  error   de cobro mensual ",
            "body": "NECESITO nota de credito por cargo duplicado en la factura.",
            "created_utc": "2026-02-01T10:02:00Z",
            "label": "facturacion_pagos",
        },
        # Inyección de fórmula repetida 2 veces -> debe ir a cuarentena y deduplicarse en export
        {
            "ticket_id": "TKT-SEC-0003",
            "customer_email": "c@soporte-nlp.example",
            "channel": "web_portal",
            "subject": "=HYPERLINK(\"http://evil.example\")",
            "body": "Cuerpo con DNI 32.111.222",
            "created_utc": "2026-02-01T10:03:00Z",
            "label": "soporte_tecnico",
        },
        {
            "ticket_id": "TKT-SEC-0003",
            "customer_email": "c@soporte-nlp.example",
            "channel": "web_portal",
            "subject": "=HYPERLINK(\"http://evil.example\")",
            "body": "Cuerpo con DNI 32.111.222",
            "created_utc": "2026-02-01T10:03:00Z",
            "label": "soporte_tecnico",
        },
    ]

    etl = validate_and_mask_tickets(rows, require_label=True)
    assert len(etl.valid_tickets) == 1
    assert etl.duplicates_skipped == 2
    assert len(etl.quarantine) == 2
    assert not security.contains_unmasked_pii(etl.quarantine[0].redacted_payload)

    # Verificar que _export_quarantine deduplica los 2 registros idénticos a 1 fila
    from nlp_triage.pipeline import _export_quarantine

    q_path, unique_cnt = _export_quarantine(tmp_path / "quarantine", etl.quarantine)
    assert unique_cnt == 1
    with q_path.open("r", encoding="utf-8", newline="") as fh:
        q_rows = list(csv.DictReader(fh))
    assert len(q_rows) == 1


@pytest.mark.parametrize("bad_part", ["../secret.txt", "..", "a/b", "a\\b", "foo..bar", ""])
def test_safe_subpath_blocks_path_traversal_cwe22(tmp_path: Path, bad_part: str) -> None:
    with pytest.raises(ValueError):
        security.safe_subpath(tmp_path, bad_part)


def test_config_bounds_and_cli_rejects_invalid_threshold(tmp_path: Path, monkeypatch) -> None:
    with pytest.raises(ValueError, match="CONFIDENCE_THRESHOLD"):
        _make_cfg(tmp_path, confidence_threshold=0.10)
    with pytest.raises(ValueError, match="MIN_CLASS_MARGIN"):
        _make_cfg(tmp_path, min_class_margin=0.95)
    with pytest.raises(ValueError, match="TRAIN_TICKETS_COUNT"):
        _make_cfg(tmp_path, train_tickets_count=10)
    with pytest.raises(ValueError, match="MODEL_CLOUD_URI"):
        _make_cfg(tmp_path, model_cloud_uri="http://insecure.bucket/model.joblib")
    ok_cloud = _make_cfg(tmp_path, model_cloud_uri="s3://ml-artifacts-prod/nlp/v1/ticket_classifier.joblib")
    assert ok_cloud.model_cloud_uri.startswith("s3://")

    monkeypatch.setenv("MODEL_DIR", str(tmp_path / "models"))
    monkeypatch.setenv("EXPORT_DIR", str(tmp_path / "exports"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "quarantine"))
    monkeypatch.setenv("AUDIT_DB_PATH", str(tmp_path / "warehouse" / "audit.db"))

    assert main(["--threshold", "0.05"]) == 1


def test_sqlite_wal_audit_is_immutable(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    report = run_nlp_triage_pipeline(cfg)

    with closing(sqlite3.connect(str(cfg.audit_db_path))) as conn:
        mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
        assert str(mode).lower() == "wal"

        with pytest.raises(sqlite3.DatabaseError, match="inmutable"):
            conn.execute("UPDATE nlp_pipeline_runs SET status = 'TAMPERED' WHERE run_id = ?", (report.run_id,))

        with pytest.raises(sqlite3.DatabaseError, match="inmutable"):
            conn.execute("DELETE FROM nlp_pipeline_runs WHERE run_id = ?", (report.run_id,))


def test_logger_uses_utc_gmtime_and_z_suffix() -> None:
    log = get_logger("nlp_triage.test_utc")
    assert log.handlers
    fmt = log.handlers[0].formatter
    assert fmt is not None
    assert fmt.converter is time.gmtime
    rec = logging.LogRecord("nlp_triage.test_utc", logging.INFO, __file__, 1, "hola", (), None)
    rendered = fmt.format(rec)
    assert "Z |" in rendered


def test_rust_vs_python_fallback_parity(monkeypatch) -> None:
    samples = ["=CMD|' /C calc'!A0", "+1+1", "-12.5", "\t=1", "normal text", "@SUM(A1:A2)"]
    email = "  Cliente.Prueba@soporte-nlp.example "

    active_hash = security.hash_pii_email(email)
    active_single = [security.sanitize_csv_value(s) for s in samples]
    active_batch = security.sanitize_csv_values_batch(samples)

    monkeypatch.setattr(security, "_hash_pii_email_rs", None)
    monkeypatch.setattr(security, "_sanitize_csv_value_rs", None)
    monkeypatch.setattr(security, "_sanitize_csv_batch_rs", None)

    py_hash = security.hash_pii_email(email)
    py_single = [security.sanitize_csv_value(s) for s in samples]
    py_batch = security.sanitize_csv_values_batch(samples)

    assert active_hash == py_hash
    assert active_single == py_single
    assert active_batch == py_batch
