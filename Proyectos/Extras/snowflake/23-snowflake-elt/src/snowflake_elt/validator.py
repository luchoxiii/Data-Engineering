"""Auditoría estática del Proyecto 23: Blueprint SQL Snowflake, Containerfile, script PowerShell y stage data."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class SnowflakeValidationReport:
    passed: bool
    checks_passed: list[str]
    issues: list[str]


def validate_snowflake_assets(project_root: Path) -> SnowflakeValidationReport:
    checks: list[str] = []
    issues: list[str] = []

    # 1. Blueprint SQL Snowflake completo
    sql_file = project_root / "sql" / "01_snowflake_elt_objects.sql"
    if not sql_file.exists():
        issues.append("Falta sql/01_snowflake_elt_objects.sql")
    else:
        sql_txt = sql_file.read_text(encoding="utf-8")
        required_tokens = (
            "FILE FORMAT",
            "STAGE",
            "STORAGE_INTEGRATION",
            "COPY INTO",
            "ON_ERROR = 'CONTINUE'",
            "QUARANTINE_ORDERS",
            "STREAM",
            "TASK",
            "SYSTEM$STREAM_HAS_DATA",
            "MERGE INTO",
            "DYNAMIC TABLE",
            "TARGET_LAG",
        )
        missing_tokens = [tok for tok in required_tokens if tok not in sql_txt]
        if missing_tokens:
            issues.append(f"Blueprint SQL omite cláusulas requeridas: {', '.join(missing_tokens)}")
        elif "AWS_KEY_ID" in sql_txt or "AWS_SECRET_KEY" in sql_txt:
            issues.append("Blueprint SQL contiene credenciales AWS estáticas prohibidas (usar STORAGE_INTEGRATION)")
        else:
            checks.append("sql/01_snowflake_elt_objects.sql completo (FileFormat, Stage, COPY, Quarantine, Stream, Task, DynamicTable)")

    # 2. Archivos Stage de ejemplo
    stage_dir = project_root / "data" / "stage"
    stage_files = list(stage_dir.glob("*.csv")) if stage_dir.exists() else []
    if not stage_files:
        issues.append("Faltan archivos CSV en data/stage/")
    else:
        checks.append(f"data/stage/ validado ({len(stage_files)} archivos stage listos)")

    # 3. Containerfile rootless FQDN
    cf = project_root / "Containerfile"
    if not cf.exists():
        issues.append("Falta Containerfile")
    else:
        cf_txt = cf.read_text(encoding="utf-8")
        if "docker.io/library/python:3.11-slim" in cf_txt and "USER appuser" in cf_txt:
            checks.append("Containerfile validado (FQDN Python 3.11 + USER appuser)")
        else:
            issues.append("Containerfile no cumple estándar FQDN/USER appuser")

    # 4. Script PowerShell endurecido
    ps1 = project_root / "scripts" / "deploy_snowflake_elt.ps1"
    if not ps1.exists():
        issues.append("Falta scripts/deploy_snowflake_elt.ps1")
    else:
        ps1_txt = ps1.read_text(encoding="utf-8")
        if "Set-StrictMode" in ps1_txt and "ValidatePattern" in ps1_txt and "$DryRun" in ps1_txt:
            checks.append("scripts/deploy_snowflake_elt.ps1 validado (Set-StrictMode + ValidatePattern + DryRun)")
        else:
            issues.append("scripts/deploy_snowflake_elt.ps1 incompleto")

    return SnowflakeValidationReport(passed=(len(issues) == 0), checks_passed=checks, issues=issues)
