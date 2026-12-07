"""Validador estático de contrato JSON Schema, Dataflow Beam, BigQuery SQL, Compose y OWASP."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

SECRET_LEAK_RE = re.compile(
    r"(AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z_-]{35}|ya29\.[A-Za-z0-9_-]{10,}|"
    r"-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|dapi[a-z0-9-]{16,}|Bearer\s+[A-Za-z0-9._-]{20,})",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class StreamingValidationReport:
    is_valid: bool
    checks_passed: tuple[str, ...]
    errors: tuple[str, ...] = field(default_factory=tuple)


def validate_streaming_artifacts(project_root: Path) -> StreamingValidationReport:
    """Audita contrato de eventos, pipeline Dataflow, DDL BigQuery, Kafka Compose y scripts GCP."""
    errors: list[str] = []
    passed: list[str] = []

    schema_path = project_root / "schemas" / "order_event.schema.json"
    beam_path = project_root / "src" / "streaming_pipeline" / "dataflow_pipeline.py"
    bq_ddl = project_root / "sql" / "01_bigquery_streaming_schema.sql"
    bq_mon = project_root / "sql" / "02_realtime_monitoring_queries.sql"
    compose_path = project_root / "docker-compose.yml"
    setup_ps1 = project_root / "scripts" / "setup_gcp_streaming.ps1"
    setup_sh = project_root / "scripts" / "setup_gcp_streaming.sh"

    if not schema_path.exists():
        errors.append("Falta schemas/order_event.schema.json")
    else:
        schema_doc = json.loads(schema_path.read_text(encoding="utf-8"))
        if schema_doc.get("additionalProperties") is not False:
            errors.append("order_event.schema.json debe fijar additionalProperties=false.")
        elif len(schema_doc.get("required", [])) >= 10:
            passed.append("event_contract_schema_strict")
        else:
            errors.append("order_event.schema.json no declara los 10 campos obligatorios.")

    if not beam_path.exists():
        errors.append("Falta src/streaming_pipeline/dataflow_pipeline.py")
    else:
        beam_src = beam_path.read_text(encoding="utf-8")
        for tok, label in (
            ("ReadFromPubSub", "beam_pubsub_source"),
            ("TaggedOutput", "beam_dlq_side_output"),
            ("FixedWindows", "beam_tumbling_windows"),
            ("allowed_lateness", "beam_allowed_lateness"),
            ("WriteToBigQuery", "beam_bigquery_sink"),
        ):
            if tok not in beam_src:
                errors.append(f"dataflow_pipeline.py carece del patrón obligatorio '{tok}'.")
            else:
                passed.append(label)

    if not bq_ddl.exists():
        errors.append("Falta sql/01_bigquery_streaming_schema.sql")
    else:
        ddl_txt = bq_ddl.read_text(encoding="utf-8")
        if "PARTITION BY DATE(event_ts)" in ddl_txt and "QUALIFY ROW_NUMBER()" in ddl_txt:
            passed.append("bigquery_partitioned_and_dedup_view")
        else:
            errors.append("01_bigquery_streaming_schema.sql debe incluir partición DATE(event_ts) y vista deduplicada.")

    if not bq_mon.exists():
        errors.append("Falta sql/02_realtime_monitoring_queries.sql")
    else:
        passed.append("realtime_monitoring_sql_present")

    if not compose_path.exists():
        errors.append("Falta docker-compose.yml (broker Kafka local)")
    else:
        dc = compose_path.read_text(encoding="utf-8")
        if "127.0.0.1:" in dc and "no-new-privileges:true" in dc and "cap_drop:" in dc and ":latest" not in dc:
            passed.append("kafka_compose_hardened_owasp_a05")
        else:
            errors.append("docker-compose.yml debe aplicar 127.0.0.1, no-new-privileges, cap_drop y versión fija.")

    if not setup_ps1.exists() or "ValidatePattern" not in setup_ps1.read_text(encoding="utf-8"):
        errors.append("scripts/setup_gcp_streaming.ps1 faltante o sin [ValidatePattern] (CWE-78).")
    else:
        passed.append("gcp_scripts_validated_cwe78")

    for target in (schema_path, beam_path, bq_ddl, bq_mon, compose_path, setup_ps1, setup_sh):
        if target.exists() and SECRET_LEAK_RE.search(target.read_text(encoding="utf-8")):
            errors.append(f"[OWASP A02] Secreto/credencial detectado en '{target.name}'.")
    if not any("OWASP A02" in e for e in errors):
        passed.append("zero_hardcoded_secrets")

    return StreamingValidationReport(
        is_valid=(len(errors) == 0),
        checks_passed=tuple(passed),
        errors=tuple(errors),
    )
