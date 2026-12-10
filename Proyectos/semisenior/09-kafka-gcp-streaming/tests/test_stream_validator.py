"""Pruebas del validador estático de contrato JSON Schema, Dataflow Beam, BigQuery y OWASP."""

from __future__ import annotations

import shutil
from pathlib import Path

from streaming_pipeline.stream_validator import validate_streaming_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_streaming_artifacts_pass_all_architecture_and_owasp_checks() -> None:
    report = validate_streaming_artifacts(PROJECT_ROOT)
    assert report.is_valid, f"Errores inesperados: {report.errors}"
    for expected in (
        "event_contract_schema_strict",
        "beam_pubsub_source",
        "beam_dlq_side_output",
        "beam_tumbling_windows",
        "beam_allowed_lateness",
        "beam_late_trigger",
        "beam_dataflow_serialization",
        "beam_dlq_pii_redaction",
        "beam_bigquery_sink",
        "bigquery_partitioned_and_dedup_view",
        "kafka_compose_hardened_owasp_a05",
        "gcp_scripts_validated_cwe78",
        "zero_hardcoded_secrets",
    ):
        assert expected in report.checks_passed


def test_stream_validator_detects_leaked_gcp_api_key(tmp_path: Path) -> None:
    for folder in ("schemas", "src", "sql", "scripts"):
        shutil.copytree(PROJECT_ROOT / folder, tmp_path / folder)
    shutil.copy2(PROJECT_ROOT / "docker-compose.yml", tmp_path / "docker-compose.yml")

    sql_file = tmp_path / "sql" / "02_realtime_monitoring_queries.sql"
    sql_file.write_text(
        sql_file.read_text(encoding="utf-8") + "\n-- AIzaSyDaGmWKa4JsXZ-HjGw7ISLn_3namBGewQe\n",
        encoding="utf-8",
    )
    report = validate_streaming_artifacts(tmp_path)
    assert not report.is_valid
    assert any("OWASP A02" in e for e in report.errors)
