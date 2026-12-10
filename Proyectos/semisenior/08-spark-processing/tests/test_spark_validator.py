"""Pruebas del validador estático PySpark, optimizaciones distribuidas y control de secretos."""

from __future__ import annotations

import shutil
from pathlib import Path

from spark_processing.spark_validator import validate_spark_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_spark_artifacts_pass_all_best_practice_and_owasp_checks() -> None:
    report = validate_spark_artifacts(PROJECT_ROOT)
    assert report.is_valid, f"Errores inesperados: {report.errors}"
    for expected in (
        "explicit_struct_schemas",
        "broadcast_join_optimization",
        "adaptive_query_execution",
        "aqe_skew_join_enabled",
        "ansi_safe_casting",
        "spark_quarantine_governance",
        "pii_pseudonymization",
        "emr_standalone_entrypoint",
        "analytical_window_functions",
        "execution_plan_inspection",
        "hive_parquet_partitioning",
        "salting_skew_mitigation",
        "zero_hardcoded_cloud_secrets",
    ):
        assert expected in report.checks_passed


def test_spark_validator_detects_leaked_aws_key_in_notebook(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "src", tmp_path / "src")
    shutil.copytree(PROJECT_ROOT / "notebooks", tmp_path / "notebooks")
    shutil.copytree(PROJECT_ROOT / "scripts", tmp_path / "scripts")

    nb = tmp_path / "notebooks" / "01_distributed_spark_benchmark.py"
    nb.write_text(
        nb.read_text(encoding="utf-8") + '\n# leaked = "AKIAIOSFODNN7EXAMPLE"\n',
        encoding="utf-8",
    )
    report = validate_spark_artifacts(tmp_path)
    assert not report.is_valid
    assert any("OWASP A02" in e for e in report.errors)
