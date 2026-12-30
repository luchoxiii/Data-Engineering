"""Validador estático de arquitectura, seguridad y gobernanza para la Plataforma Empresarial (Proyecto 15)."""

from __future__ import annotations

import ast
from dataclasses import dataclass, field
from pathlib import Path

import yaml

from .security import scan_for_secrets


@dataclass(frozen=True)
class PlatformValidationReport:
    passed: bool
    checks_passed: list[str]
    issues: list[str] = field(default_factory=list)


def validate_platform_stack(project_root: Path) -> PlatformValidationReport:
    """Audita Terraform, Airflow DAG, dbt 1.11+, Compose OWASP A05, Containerfile, PowerShell y AST."""
    root = project_root.resolve()
    checks: list[str] = []
    issues: list[str] = []

    # 1. Terraform KMS + S3 public block + TLS-only + least privilege
    tf_main = root / "terraform" / "main.tf"
    if tf_main.exists():
        txt = tf_main.read_text(encoding="utf-8")
        req = ("enable_key_rotation", "block_public_acls", "aws:SecureTransport", "aws:kms", "aws_iam_policy")
        if all(tok in txt for tok in req) and '"*"' not in txt:
            checks.append("terraform_lakehouse_kms_tls_hardened")
        else:
            issues.append("terraform/main.tf sin controles KMS/TLS/bloqueo público o con wildcard IAM.")
    else:
        issues.append("Falta terraform/main.tf.")

    # 2. Airflow DAG AST + catchup=False + max_active_runs=1 + TaskGroup
    dag_file = root / "dags" / "enterprise_platform_dag.py"
    if dag_file.exists():
        dtxt = dag_file.read_text(encoding="utf-8")
        try:
            ast.parse(dtxt, filename=str(dag_file))
            if "catchup=False" in dtxt and "max_active_runs=1" in dtxt and "TaskGroup" in dtxt:
                checks.append("airflow_dag_ast_and_guardrails_valid")
            else:
                issues.append("DAG Airflow sin catchup=False, max_active_runs=1 o TaskGroup.")
        except SyntaxError as exc:
            issues.append(f"Error de sintaxis en DAG Airflow: {exc}")
    else:
        issues.append("Falta dags/enterprise_platform_dag.py.")

    # 3. dbt profiles con env_var() y schema.yml con data_tests:
    dbt_prof = root / "dbt" / "profiles.yml"
    dbt_schema = root / "dbt" / "models" / "marts" / "schema.yml"
    if dbt_prof.exists() and dbt_schema.exists():
        ptxt = dbt_prof.read_text(encoding="utf-8")
        stxt = dbt_schema.read_text(encoding="utf-8")
        if "env_var(" in ptxt and "data_tests:" in stxt:
            checks.append("dbt_env_var_and_v111_data_tests_valid")
        else:
            issues.append("dbt sin env_var() en profiles.yml o sin sintaxis moderna data_tests:.")
    else:
        issues.append("Faltan archivos dbt/profiles.yml o dbt/models/marts/schema.yml.")

    # 4. compose.yaml OWASP A05 (127.0.0.1, cap_drop ALL, no-new-privileges, sin :latest)
    compose = root / "compose.yaml"
    if compose.exists():
        ctxt = compose.read_text(encoding="utf-8")
        doc = yaml.safe_load(ctxt)
        if (
            isinstance(doc, dict)
            and "127.0.0.1:" in ctxt
            and "no-new-privileges:true" in ctxt
            and "ALL" in ctxt
            and ":latest" not in ctxt
        ):
            checks.append("compose_owasp_a05_hardened")
        else:
            issues.append("compose.yaml incumple bind 127.0.0.1, cap_drop ALL, no-new-privileges o usa :latest.")
    else:
        issues.append("Falta compose.yaml.")

    # 5. Containerfile OCI rootless + PowerShell CWE-78
    cf = root / "Containerfile"
    if cf.exists() and "USER appuser" in cf.read_text(encoding="utf-8") and "docker.io/library/python:" in cf.read_text(encoding="utf-8"):
        checks.append("containerfile_rootless_oci")
    else:
        issues.append("Containerfile sin USER appuser o imagen FQDN.")

    ps1 = root / "scripts" / "deploy_platform.ps1"
    if ps1.exists() and "[ValidatePattern" in ps1.read_text(encoding="utf-8") and "Set-StrictMode" in ps1.read_text(encoding="utf-8"):
        checks.append("deploy_script_cwe78_hardened")
    else:
        issues.append("scripts/deploy_platform.ps1 sin ValidatePattern o Set-StrictMode.")

    # 6. AST Python + cero secretos en el repositorio
    for folder in ("src", "dags", "terraform", "dbt", "scripts", "docs"):
        base = root / folder
        if not base.exists():
            continue
        for fp in sorted(base.rglob("*")):
            if not fp.is_file() or fp.suffix.lower() not in {".py", ".tf", ".yaml", ".yml", ".sql", ".ps1", ".md"}:
                continue
            txt = fp.read_text(encoding="utf-8")
            if fp.suffix.lower() == ".py":
                try:
                    ast.parse(txt, filename=str(fp))
                except SyntaxError as exc:
                    issues.append(f"AST error en {fp.relative_to(root).as_posix()}: {exc}")
            hits = scan_for_secrets(txt)
            if hits:
                issues.append(f"Posible secreto hardcodeado en {fp.relative_to(root).as_posix()} ({hits})")

    if not any("AST error" in i or "secreto" in i for i in issues):
        checks.append("zero_secrets_and_ast_clean")

    return PlatformValidationReport(passed=len(issues) == 0, checks_passed=checks, issues=issues)
