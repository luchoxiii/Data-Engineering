"""Validador estático de arquitectura, Flink, Kafka Compose, PCI-DSS y OWASP para Proyecto 12."""

from __future__ import annotations

import ast
import json
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from .security import contains_raw_pan

HARDCODED_SECRET_RE = re.compile(
    r"""(?i)(api_key|password|secret|token)\s*[:=]\s*['"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{8,}['"]"""
)


@dataclass(frozen=True)
class FintechValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]


def validate_fintech_artifacts(project_root: Path) -> FintechValidationReport:
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    # 1. JSON Schema estricto
    schema_p = root / "schemas" / "transaction_event_v1.schema.json"
    if schema_p.exists():
        try:
            sc = json.loads(schema_p.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            errors.append(f"JSON Schema inválido o demasiado profundo (CWE-674): {type(exc).__name__}")
            sc = {}
        if sc:
            if sc.get("additionalProperties") is False and "card_token" in sc.get("required", []):
                checks.append("transaction_json_schema_strict_pci_safe")
            else:
                errors.append("JSON Schema debe exigir additionalProperties=false y card_token.")
    else:
        errors.append("Falta schemas/transaction_event_v1.schema.json")

    # 2. Apache Flink SQL job
    flink_sql = root / "flink" / "fraud_detection_job.sql"
    if flink_sql.exists():
        raw = flink_sql.read_text(encoding="utf-8")
        if all(
            tok in raw
            for tok in (
                "WATERMARK",
                "HOP(",
                "DESCRIPTOR(event_ts)",
                "CAST(window_end AS TIMESTAMP_LTZ(3))",
                "MATCH_RECOGNIZE",
                "kafka_fraud_alerts",
                "v_transactions_usd",
                "'json.timestamp-format.standard' = 'ISO-8601'",
                "'properties.auto.offset.reset' = 'earliest'",
                "PRIMARY KEY (tx_id, alert_rule)",
            )
        ):
            checks.append("flink_sql_watermark_hop_cep_present")
        else:
            errors.append(
                "flink/fraud_detection_job.sql incompleto (WATERMARK/HOP/MATCH_RECOGNIZE/ISO-8601/auto.offset.reset/PK compuesta)."
            )
    else:
        errors.append("Falta flink/fraud_detection_job.sql")

    # 3. PyFlink job AST + EXACTLY_ONCE + RocksDB
    pyflink = root / "flink" / "pyflink_job.py"
    if pyflink.exists():
        src = pyflink.read_text(encoding="utf-8")
        try:
            ast.parse(src, filename=str(pyflink))
            if "EXACTLY_ONCE" in src and "enable_checkpointing" in src and "rocksdb" in src:
                checks.append("pyflink_exactly_once_checkpointing")
            else:
                errors.append("flink/pyflink_job.py sin checkpointing EXACTLY_ONCE o state.backend.type=rocksdb.")
        except SyntaxError as exc:
            errors.append(f"Sintaxis inválida en pyflink_job.py: {exc}")
    else:
        errors.append("Falta flink/pyflink_job.py")

    # 4. Compose Kafka + Flink endurecido OWASP A05 + Containerfile.flink con conector Kafka
    compose = root / "compose.yaml"
    cf_flink = root / "Containerfile.flink"
    if compose.exists() and cf_flink.exists():
        craw = compose.read_text(encoding="utf-8")
        fraw = cf_flink.read_text(encoding="utf-8")
        cdata = yaml.safe_load(craw)
        if (
            isinstance(cdata, dict)
            and all(
                m in craw
                for m in (
                    "127.0.0.1:9092:9092",
                    "127.0.0.1:8081:8081",
                    "INTERNAL://kafka:29092",
                    "Containerfile.flink",
                    "CLUSTER_ID:",
                    "no-new-privileges:true",
                    "cap_drop",
                    "rocksdb",
                )
            )
            and "flink-sql-connector-kafka" in fraw
            and "USER flink" in fraw
        ):
            checks.append("compose_kafka_flink_hardened_owasp_a05")
        else:
            errors.append("compose.yaml o Containerfile.flink sin endurecimiento OWASP A05, RocksDB o conector Kafka.")
    else:
        errors.append("Falta compose.yaml o Containerfile.flink")

    # 5. DDL BigQuery + DDL Redshift dedicado + consultas BI (BigQuery y Redshift)
    ddl = root / "sql" / "01_bigquery_redshift_ddl.sql"
    bi_sql = root / "sql" / "02_fintech_analytics_bi.sql"
    rs_ddl = root / "sql" / "03_redshift_ddl.sql"
    rs_bi = root / "sql" / "04_redshift_analytics_bi.sql"
    if (
        ddl.exists()
        and bi_sql.exists()
        and rs_ddl.exists()
        and rs_bi.exists()
        and "PARTITION BY event_date, tx_id" in ddl.read_text(encoding="utf-8")
        and "TIMESTAMP_TRUNC(" in bi_sql.read_text(encoding="utf-8")
        and all(k in rs_ddl.read_text(encoding="utf-8") for k in ("DISTKEY", "SORTKEY", "fintech_fraud_alerts"))
        and all(k in rs_bi.read_text(encoding="utf-8") for k in ("DATE_TRUNC('hour'", "LISTAGG"))
    ):
        checks.append("bigquery_redshift_ddl_and_bi_sql_present")
    else:
        errors.append("Faltan o están incompletos los scripts SQL de BigQuery/Redshift (01..04).")

    # 6. Dashboard BI JSON
    dash = root / "dashboards" / "fintech_fraud_dashboard.json"
    if dash.exists():
        try:
            dobj = json.loads(dash.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            errors.append(f"Dashboard BI JSON inválido o demasiado profundo (CWE-674): {type(exc).__name__}")
            dobj = {}
        if dobj:
            if dobj.get("kpis") and dobj.get("panels"):
                checks.append("bi_fraud_dashboard_spec_valid")
            else:
                errors.append("dashboards/fintech_fraud_dashboard.json incompleto.")
    else:
        errors.append("Falta dashboards/fintech_fraud_dashboard.json")

    # 7. Documento de garantías de entrega y reprocesamiento
    doc = root / "docs" / "GUARANTEES_AND_REPROCESSING.md"
    if doc.exists():
        draw = doc.read_text(encoding="utf-8").lower()
        if all(k in draw for k in ("exactly-once", "watermark", "re-procesamiento", "pci-dss")):
            checks.append("guarantees_and_reprocessing_doc_complete")
        else:
            errors.append("docs/GUARANTEES_AND_REPROCESSING.md incompleto.")
    else:
        errors.append("Falta docs/GUARANTEES_AND_REPROCESSING.md")

    # 8. Containerfile rootless (copia Containerfile.flink para --validate-fintech dentro del contenedor)
    cf = root / "Containerfile"
    if cf.exists():
        cf_txt = cf.read_text(encoding="utf-8")
        if "USER appuser" in cf_txt and "Containerfile.flink" in cf_txt:
            checks.append("containerfile_rootless_appuser")
        else:
            errors.append("Containerfile sin USER appuser o sin COPY de Containerfile.flink.")
    else:
        errors.append("Containerfile faltante.")

    # 9. Deploy script protegido CWE-78
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Falta script PowerShell con [ValidatePattern] (CWE-78).")

    # 10. Cero PANs reales ni secretos hardcodeados en todo el proyecto
    pan_hits: list[str] = []
    sec_hits: list[str] = []
    for folder in ("src", "flink", "sql", "schemas", "dashboards"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".py", ".sql", ".json", ".yml", ".yaml"}:
                txt = f.read_text(encoding="utf-8")
                if contains_raw_pan(txt):
                    pan_hits.append(f.relative_to(root).as_posix())
                if any(HARDCODED_SECRET_RE.search(ln) and "getenv" not in ln for ln in txt.splitlines()):
                    sec_hits.append(f.relative_to(root).as_posix())
    if pan_hits:
        errors.append(f"Posibles PANs reales detectados en el repo (PCI-DSS): {pan_hits}")
    else:
        checks.append("pci_dss_zero_real_pans_in_repo")
    if sec_hits:
        errors.append(f"Posibles secretos hardcodeados en: {sec_hits}")
    else:
        checks.append("zero_hardcoded_secrets_repo")

    return FintechValidationReport(passed=len(errors) == 0, checks_passed=checks, errors=errors)
