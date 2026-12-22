"""Validador estático de artefactos PySpark, optimizaciones distribuidas y controles OWASP."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from pathlib import Path

SECRET_LEAK_RE = re.compile(
    r"(AKIA[0-9A-Z]{16}|aws_secret_access_key\s*=|dapi[a-z0-9-]{16,}|"
    r"AccountKey\s*=|-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|Bearer\s+[A-Za-z0-9._-]{20,})",
    re.IGNORECASE,
)


@dataclass(frozen=True)
class SparkValidationReport:
    is_valid: bool
    checks_passed: tuple[str, ...]
    errors: tuple[str, ...] = field(default_factory=tuple)


def validate_spark_artifacts(project_root: Path) -> SparkValidationReport:
    """Audita job PySpark, notebook, config de cluster EMR/Databricks y reglas OWASP."""
    errors: list[str] = []
    passed: list[str] = []

    spark_job = project_root / "src" / "spark_processing" / "spark_job.py"
    notebook = project_root / "notebooks" / "01_distributed_spark_benchmark.py"
    dbx_job = project_root / "scripts" / "databricks_job.json"
    emr_ps1 = project_root / "scripts" / "submit_emr_step.ps1"

    if not spark_job.exists():
        errors.append("Falta src/spark_processing/spark_job.py")
    else:
        job_src = spark_job.read_text(encoding="utf-8")
        if "inferSchema" in job_src and "True" in job_src and 'inferSchema", True' in job_src:
            errors.append("spark_job.py no debe usar inferSchema=True en producción (usar StructType).")
        if "try_to_date(" in job_src:
            errors.append("spark_job.py no debe usar try_to_date() (inexistente en Spark 3.5 OSS; usar try_cast(... as date)).")
        for token, label in (
            ("StructType", "explicit_struct_schemas"),
            ("F.broadcast", "broadcast_join_optimization"),
            ("spark.sql.adaptive.enabled", "adaptive_query_execution"),
            ("spark.sql.adaptive.skewJoin.enabled", "aqe_skew_join_enabled"),
            ("try_cast", "ansi_safe_casting"),
            ("rejection_reason", "spark_quarantine_governance"),
            ("customer_id_sha256", "pii_pseudonymization"),
            ("StorageLevel.MEMORY_AND_DISK", "spark_dataframe_persistence"),
            ("PYSPARK_PYTHON", "spark_python_runtime_pinning"),
            ("outputTimestampType", "parquet_cross_engine_interop"),
            ("Window.partitionBy", "analytical_window_functions"),
            (".explain(", "execution_plan_inspection"),
            (".partitionBy(", "hive_parquet_partitioning"),
            ("salt", "salting_skew_mitigation"),
            ('if __name__ == "__main__":', "emr_standalone_entrypoint"),
        ):
            if token not in job_src:
                errors.append(f"spark_job.py carece del patrón obligatorio '{token}'.")
            else:
                passed.append(label)

    if not notebook.exists():
        errors.append("Falta notebooks/01_distributed_spark_benchmark.py")
    else:
        nb_src = notebook.read_text(encoding="utf-8")
        if "try_to_date(" in nb_src:
            errors.append("Notebook PySpark no debe usar try_to_date() (inexistente en Spark 3.5 OSS; usar try_cast(... as date)).")
        elif "explain" not in nb_src or "broadcast" not in nb_src or "StructType" not in nb_src or "try_cast" not in nb_src:
            errors.append(
                "Notebook PySpark debe incluir StructType explícito, try_cast (ANSI Mode), inspección .explain y broadcast join."
            )
        else:
            passed.append("pyspark_notebook_complete")

    if not dbx_job.exists():
        errors.append("Falta scripts/databricks_job.json")
    else:
        try:
            job_cfg = json.loads(dbx_job.read_text(encoding="utf-8"))
            tasks = job_cfg.get("tasks") or []
            if not tasks:
                errors.append("scripts/databricks_job.json debe declarar al menos una tarea en 'tasks'.")
            else:
                cluster = tasks[0].get("new_cluster") or {}
                if cluster.get("data_security_mode") not in {"SINGLE_USER", "USER_ISOLATION"}:
                    errors.append(
                        "scripts/databricks_job.json debe fijar data_security_mode SINGLE_USER/USER_ISOLATION para Unity Catalog."
                    )
                elif not cluster.get("custom_tags"):
                    errors.append("scripts/databricks_job.json debe incluir custom_tags de gobernanza/FinOps.")
                else:
                    passed.append("databricks_job_spec_valid")
        except Exception as exc:
            errors.append(f"JSON inválido en scripts/databricks_job.json: {exc}")

    if not emr_ps1.exists():
        errors.append("Falta scripts/submit_emr_step.ps1")
    else:
        emr_txt = emr_ps1.read_text(encoding="utf-8")
        if "ValidatePattern" not in emr_txt:
            errors.append("scripts/submit_emr_step.ps1 debe validar parámetros con [ValidatePattern] (CWE-78).")
        elif "--sse AES256" not in emr_txt or "file://" not in emr_txt:
            errors.append(
                "scripts/submit_emr_step.ps1 debe usar cifrado --sse AES256 y pasar --steps vía archivo file://."
            )
        else:
            passed.append("emr_script_parameter_validation")

    # Escaneo anti-secretos OWASP A02 sobre todos los artefactos
    scan_targets = [p for p in (spark_job, notebook, dbx_job, emr_ps1) if p.exists()]
    emr_sh = project_root / "scripts" / "submit_emr_step.sh"
    if emr_sh.exists():
        scan_targets.append(emr_sh)
    for artifact in scan_targets:
        if SECRET_LEAK_RE.search(artifact.read_text(encoding="utf-8")):
            errors.append(f"[OWASP A02] Posible secreto/credencial detectada en '{artifact.name}'.")
    if not any("OWASP A02" in e for e in errors):
        passed.append("zero_hardcoded_cloud_secrets")

    return SparkValidationReport(
        is_valid=(len(errors) == 0),
        checks_passed=tuple(passed),
        errors=tuple(errors),
    )
