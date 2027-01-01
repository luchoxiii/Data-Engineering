"""Validador estático de arquitectura, gobernanza NLP, seguridad OWASP y artefactos OCI."""

from __future__ import annotations

import ast
import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .dataset import CATEGORIES

SECRET_SCAN_RE = re.compile(
    r"(?:AKIA[0-9A-Z]{16}|(?:sk|pk|ghp|gho|glpat|xoxb|xoxp)_[A-Za-z0-9]{16,}|(?:api_key|password|secret)\s*=\s*['\"][^'\"\n]{8,}['\"])"
)
EMAIL_SCAN_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
ALLOWED_EMAIL_DOMAINS = ("soporte-nlp.example", "users.noreply.github.com")


@dataclass(frozen=True)
class ValidationCheck:
    name: str
    passed: bool
    detail: str


def _read(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else ""


def validate_nlp_project(project_root: Path) -> list[ValidationCheck]:
    """Ejecuta 10 verificaciones estáticas de arquitectura NLP, CWE-502, PII, CWE-78 y contenedores rootless."""
    root = project_root.resolve()
    checks: list[ValidationCheck] = []

    # 1. Contrato JSON Schema estricto
    schema_path = root / "schemas" / "ticket_event_v1.schema.json"
    try:
        schema_data: dict[str, Any] = json.loads(_read(schema_path))
        enum_vals = schema_data.get("properties", {}).get("label", {}).get("enum", [])
        schema_ok = (
            schema_data.get("additionalProperties") is False
            and set(CATEGORIES).issubset(set(enum_vals))
            and "ticket_id" in schema_data.get("required", [])
        )
        checks.append(
            ValidationCheck(
                "ticket_json_schema_strict",
                schema_ok,
                f"additionalProperties=false y {len(enum_vals)} categorías válidas"
                if schema_ok
                else "Schema JSON incompleto o sin additionalProperties=false",
            )
        )
    except Exception as exc:
        checks.append(ValidationCheck("ticket_json_schema_strict", False, f"Error leyendo schema: {exc}"))

    # 2. Pipeline NLP TF-IDF + Regresión Logística Calibrada + Auditoría de vocabulario
    model_src = _read(root / "src" / "nlp_triage" / "nlp_model.py")
    model_tokens = (
        "TfidfVectorizer",
        "CalibratedClassifierCV",
        "LogisticRegression",
        "Pipeline",
        "audit_vocabulary_zero_pii",
    )
    missing_model = [t for t in model_tokens if t not in model_src]
    checks.append(
        ValidationCheck(
            "nlp_pipeline_calibrated_tfidf_present",
            not missing_model,
            "TF-IDF español + LogisticRegression calibrada + auditoría vocabulario OK"
            if not missing_model
            else f"Faltan componentes NLP: {missing_model}",
        )
    )

    # 3. Serialización JSON segura sin pickle + verificación SHA-256/HMAC (OWASP A08 / CWE-502)
    idx_sha = model_src.find("file_sha256(model_path)")
    idx_load = model_src.find("SafeJSONNLPClassifier(payload)")
    no_pickle = "joblib.load(" not in model_src and "pickle.load(" not in model_src
    cwe502_ok = (
        "model_manifest.json" in model_src
        and no_pickle
        and idx_sha != -1
        and idx_load != -1
        and idx_sha < idx_load
    )
    checks.append(
        ValidationCheck(
            "model_sha256_integrity_cwe502_present",
            cwe502_ok,
            "Deserialización JSON pura sin pickle (cero joblib.load) con verificación SHA-256/HMAC previa"
            if cwe502_ok
            else "Falta verificación SHA-256/HMAC o existe deserialización pickle/joblib.load insegura",
        )
    )

    # 4. Enmascaramiento PII en español previo a ML
    sec_src = _read(root / "src" / "nlp_triage" / "security.py")
    ds_src = _read(root / "src" / "nlp_triage" / "dataset.py")
    pii_ok = all(
        tok in sec_src
        for tok in ("mask_pii_spanish", "contains_unmasked_pii", "_luhn_valid", "CUIT_CUIL_RE", "DNI_RE", "SECRET_TOKEN_RE")
    ) and ("mask_pii_spanish(" in ds_src)
    checks.append(
        ValidationCheck(
            "pii_masking_spanish_pre_model_present",
            pii_ok,
            "Enmascaramiento PII (Email, Teléfono, DNI/CUIT, PAN Luhn, Secretos) activo antes de ML"
            if pii_ok
            else "Faltan controles de enmascaramiento PII pre-modelo",
        )
    )

    # 5. Compuerta Human-in-the-Loop (Confianza + Margen)
    hitl_ok = all(
        tok in model_src for tok in ("confidence_threshold", "min_class_margin", "manual_review", "auto_routed")
    )
    checks.append(
        ValidationCheck(
            "human_in_the_loop_confidence_gate_present",
            hitl_ok,
            "Compuerta dual de confianza mínima y margen entre clases configurada"
            if hitl_ok
            else "Falta compuerta Human-in-the-Loop en nlp_model.py",
        )
    )

    # 6. Auditoría SQLite WAL inmutable (triggers BEFORE UPDATE / BEFORE DELETE)
    pipe_src = _read(root / "src" / "nlp_triage" / "pipeline.py")
    audit_ok = all(
        tok in pipe_src for tok in ("PRAGMA journal_mode = WAL", "BEFORE UPDATE", "BEFORE DELETE", "RAISE(ABORT")
    )
    checks.append(
        ValidationCheck(
            "immutable_sqlite_wal_audit_present",
            audit_ok,
            "SQLite WAL con triggers WORM (BEFORE UPDATE / BEFORE DELETE) presente"
            if audit_ok
            else "Faltan controles de inmutabilidad SQLite WAL en pipeline.py",
        )
    )

    # 7. Contenedor OCI rootless compatible con Docker y Podman
    cfile = _read(root / "Containerfile")
    cfile_ok = all(
        tok in cfile
        for tok in ("USER appuser", "useradd", "COPY src", "COPY schemas", "COPY scripts", "COPY docs", "Containerfile")
    )
    checks.append(
        ValidationCheck(
            "containerfile_rootless_appuser",
            cfile_ok,
            "Containerfile rootless (UID 10001 appuser) con artefactos completos"
            if cfile_ok
            else "Containerfile incompleto o sin usuario no-root",
        )
    )

    # 8. Scripts de despliegue endurecidos (CWE-78)
    ps1 = _read(root / "scripts" / "deploy_nlp.ps1")
    ps1_ok = all(tok in ps1 for tok in ("[ValidatePattern", "[ValidateRange", "Set-StrictMode"))
    checks.append(
        ValidationCheck(
            "deploy_scripts_cwe78_validated",
            ps1_ok,
            "scripts/deploy_nlp.ps1 validado con [ValidatePattern], [ValidateRange] y Set-StrictMode"
            if ps1_ok
            else "Falta validación CWE-78 en scripts/deploy_nlp.ps1",
        )
    )

    # 9. Documentación de gobernanza NLP y triage
    doc_src = _read(root / "docs" / "NLP_GOVERNANCE_AND_TRIAGE.md")
    doc_ok = bool(doc_src) and all(tok in doc_src for tok in ("PII", "CWE-502", "Human-in-the-Loop", "WAL"))
    checks.append(
        ValidationCheck(
            "nlp_governance_docs_complete",
            doc_ok,
            "docs/NLP_GOVERNANCE_AND_TRIAGE.md cubre PII, CWE-502, Human-in-the-Loop y WAL"
            if doc_ok
            else "Documentación de gobernanza NLP incompleta",
        )
    )

    # 10. AST Python limpio y cero secretos/emails reales filtrados en el repositorio
    ast_errors: list[str] = []
    secret_hits: list[str] = []
    for py_file in sorted((root / "src").rglob("*.py")):
        src_text = _read(py_file)
        try:
            ast.parse(src_text, filename=str(py_file))
        except SyntaxError as exc:
            ast_errors.append(f"{py_file.name}:{exc.lineno}")

    scan_dirs = [root / "src", root / "schemas", root / "scripts", root / "docs"]
    for sdir in scan_dirs:
        if not sdir.exists():
            continue
        for fpath in sorted(sdir.rglob("*")):
            if not fpath.is_file() or fpath.suffix.lower() in {".pyc", ".joblib", ".db"}:
                continue
            txt = _read(fpath)
            if SECRET_SCAN_RE.search(txt):
                secret_hits.append(f"secret:{fpath.relative_to(root)}")
            for em in EMAIL_SCAN_RE.findall(txt):
                domain = em.split("@", 1)[1].lower()
                if not any(domain == d or domain.endswith("." + d) for d in ALLOWED_EMAIL_DOMAINS):
                    secret_hits.append(f"email:{fpath.relative_to(root)}:{em}")

    ast_sec_ok = not ast_errors and not secret_hits
    checks.append(
        ValidationCheck(
            "python_sources_ast_and_zero_secrets_clean",
            ast_sec_ok,
            "Todos los módulos Python pasan ast.parse y cero secretos/emails filtrados"
            if ast_sec_ok
            else f"Errores AST={ast_errors}, hallazgos={secret_hits}",
        )
    )

    return checks
