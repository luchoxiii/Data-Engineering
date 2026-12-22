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


def test_spark_validator_blocks_databricks_only_try_to_date(tmp_path: Path) -> None:
    shutil.copytree(PROJECT_ROOT / "src", tmp_path / "src")
    shutil.copytree(PROJECT_ROOT / "notebooks", tmp_path / "notebooks")
    shutil.copytree(PROJECT_ROOT / "scripts", tmp_path / "scripts")

    job = tmp_path / "src" / "spark_processing" / "spark_job.py"
    job.write_text(job.read_text(encoding="utf-8") + '\n# bad = F.expr("try_to_date(x, \'yyyy-MM-dd\')")\n', encoding="utf-8")
    report = validate_spark_artifacts(tmp_path)
    assert not report.is_valid
    assert any("try_to_date" in e for e in report.errors)


def test_java_version_parser_and_preflight_blocks_java8(monkeypatch) -> None:
    import subprocess
    import pytest
    from spark_processing.spark_job import _parse_java_major, _preflight_spark_runtime

    assert _parse_java_major('java version "1.8.0_513"') == 8
    assert _parse_java_major('openjdk version "17.0.12" 2024-07-16') == 17
    assert _parse_java_major('openjdk version "21.0.3"') == 21
    assert _parse_java_major("unknown output") is None

    monkeypatch.setattr("spark_processing.spark_job.shutil.which", lambda _name: "/usr/bin/java")
    monkeypatch.setattr(
        "spark_processing.spark_job.subprocess.run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="", stderr='java version "1.8.0_513"'),
    )
    with pytest.raises(RuntimeError, match="JDK 11 o JDK 17"):
        _preflight_spark_runtime(local_mode=True)

    monkeypatch.setattr(
        "spark_processing.spark_job.subprocess.run",
        lambda *_a, **_kw: subprocess.CompletedProcess([], 0, stdout="", stderr='openjdk version "17.0.12"'),
    )
    _preflight_spark_runtime(local_mode=True)
