"""Validador estático y de seguridad DataOps: audita DAGs Airflow, dbt, Compose, GitHub Actions y OWASP."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

FORBIDDEN_TOP_LEVEL_CALLS = frozenset(
    {
        "sqlite3.connect",
        "psycopg.connect",
        "psycopg2.connect",
        "requests.get",
        "requests.post",
        "urllib.request.urlopen",
    }
)
HARDCODED_SECRET_RE = re.compile(
    r"""(?i)(password|fernet_key|secret_key|api_key|token)\s*[:=]\s*['"]?(?!\$\{|\{\{|replace_|change_me|\*+)[A-Za-z0-9_/+=-]{8,}"""
)


@dataclass(frozen=True)
class DataOpsValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]
    dags_checked: int
    dbt_models_checked: int


def _validate_airflow_dags(dags_dir: Path, checks: list[str], errors: list[str]) -> int:
    dag_files = sorted(dags_dir.glob("*_dag.py"))
    if len(dag_files) < 2:
        errors.append(f"Se esperan al menos 2 DAGs modulares en {dags_dir} (diario + backfill).")
        return len(dag_files)

    daily_ok = False
    top_level_violations: list[str] = []
    secret_hits: list[str] = []

    for dag_file in dag_files:
        src = dag_file.read_text(encoding="utf-8")
        try:
            tree = ast.parse(src, filename=str(dag_file))
        except SyntaxError as exc:
            errors.append(f"Error de sintaxis en DAG {dag_file.name}: {exc}")
            continue

        # Verificar ausencia de llamadas I/O pesadas en nivel superior del DAG (buena práctica Airflow)
        for stmt in tree.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                continue
            for node in ast.walk(stmt):
                if isinstance(node, ast.Call):
                    fn_name = ast.unparse(node.func)
                    if fn_name in FORBIDDEN_TOP_LEVEL_CALLS:
                        top_level_violations.append(f"{dag_file.name}:{node.lineno} ({fn_name})")

        if HARDCODED_SECRET_RE.search(src):
            secret_hits.append(dag_file.name)

        if dag_file.name == "retail_dataops_daily_dag.py":
            required_tokens = (
                "catchup=False",
                "retries",
                "retry_exponential_backoff",
                "execution_timeout",
                "schedule=",
                "on_failure_callback",
                "sla_miss_callback",
                "DBT_PROJECT_DIR",
                "DBT_TARGET_PATH",
                ">>",
            )
            missing = [tok for tok in required_tokens if tok not in src]
            bad_dbt_log = bool(re.search(r"dbt\s+(?:run|test)\b[^\n]*--log-path", src))
            if missing:
                errors.append(f"DAG diario incompleto, faltan controles: {missing}")
            elif bad_dbt_log:
                errors.append("DAG diario pasa --log-path después de 'dbt run/test' (en dbt 1.8+ debe ir antes: 'dbt --log-path ... run').")
            else:
                daily_ok = True

    if top_level_violations:
        errors.append(f"Llamadas I/O prohibidas en top-level del DAG: {top_level_violations}")
    if daily_ok and not top_level_violations:
        checks.append("airflow_dags_ast_and_best_practices")

    if secret_hits:
        errors.append(f"Posibles secretos hardcodeados en DAGs: {secret_hits}")
    else:
        checks.append("airflow_dags_zero_hardcoded_secrets")

    return len(dag_files)


def _validate_compose(compose_path: Path, checks: list[str], errors: list[str]) -> None:
    if not compose_path.exists():
        errors.append("Falta compose.yaml para levantar Airflow + PostgreSQL.")
        return
    raw = compose_path.read_text(encoding="utf-8")
    data = yaml.safe_load(raw)
    if not isinstance(data, dict) or "services" not in data:
        errors.append("compose.yaml inválido: falta sección 'services'.")
        return
    required_markers = (
        "127.0.0.1:5432:5432",
        "127.0.0.1:8080:8080",
        "no-new-privileges:true",
        "cap_drop",
        "POSTGRES_PASSWORD:?",
        "AIRFLOW_FERNET_KEY:?",
        "PYTHONPATH:",
        "DBT_TARGET_PATH:",
        "Containerfile.airflow",
        "healthcheck",
    )
    missing = [m for m in required_markers if m not in raw]
    if missing:
        errors.append(f"compose.yaml sin endurecimiento OWASP A05 completo: {missing}")
    else:
        checks.append("compose_hardened_owasp_a05")


def _validate_dbt(dbt_dir: Path, checks: list[str], errors: list[str]) -> int:
    profiles_path = dbt_dir / "profiles.yml"
    project_path = dbt_dir / "dbt_project.yml"
    if not profiles_path.exists() or not project_path.exists():
        errors.append("Faltan dbt/dbt_project.yml o dbt/profiles.yml.")
        return 0

    prof_raw = profiles_path.read_text(encoding="utf-8")
    if "env_var('POSTGRES_PASSWORD')" not in prof_raw or HARDCODED_SECRET_RE.search(prof_raw):
        errors.append("dbt/profiles.yml debe leer POSTGRES_PASSWORD exclusivamente vía env_var().")
    else:
        checks.append("dbt_profiles_env_var_only")

    models = sorted((dbt_dir / "models").rglob("*.sql"))
    tests = sorted((dbt_dir / "tests").rglob("*.sql"))
    mart_file = dbt_dir / "models" / "marts" / "mart_daily_sales.sql"
    mart_txt = mart_file.read_text(encoding="utf-8") if mart_file.exists() else ""
    mart_ok = "incremental" in mart_txt and "var('logical_date'" in mart_txt
    governed_models = 0
    for yml_path in sorted((dbt_dir / "models").rglob("schema.yml")):
        doc = yaml.safe_load(yml_path.read_text(encoding="utf-8")) or {}
        for m in doc.get("models", []) or []:
            meta = (m.get("config") or {}).get("meta") or m.get("meta") or {}
            if {"owner", "classification", "retention_days"}.issubset(meta.keys()):
                governed_models += 1
    if len(models) >= 3 and len(tests) >= 1 and mart_ok and governed_models >= 2:
        checks.append("dbt_models_incremental_and_tests_complete")
    else:
        errors.append(
            f"Proyecto dbt incompleto: models={len(models)}, singular_tests={len(tests)}, "
            f"mart_incremental={mart_ok}, governed_meta={governed_models}"
        )
    return len(models)


def _validate_github_ci(ci_path: Path, checks: list[str], errors: list[str]) -> None:
    if not ci_path.exists():
        errors.append("Falta workflow GitHub Actions .github/workflows/dataops-ci.yml.")
        return
    raw = ci_path.read_text(encoding="utf-8")
    data = yaml.safe_load(raw)
    if not isinstance(data, dict):
        errors.append("Workflow CI YAML inválido.")
        return
    perms = data.get("permissions")
    has_pr = "pull_request" in raw
    has_pytest = "pytest" in raw
    has_val = "--validate-dataops" in raw
    has_backfill = "--start-date" in raw
    if isinstance(perms, dict) and perms.get("contents") == "read" and has_pr and has_pytest and has_val and has_backfill:
        checks.append("github_actions_ci_hardened_and_complete")
    else:
        errors.append("Workflow GitHub Actions debe incluir permissions: contents: read, pull_request, --validate-dataops, pytest y smoke backfill.")


def validate_dataops_artifacts(project_root: Path) -> DataOpsValidationReport:
    """Audita todos los artefactos DataOps del proyecto 10 contra 12 controles de arquitectura y OWASP."""
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    dags_count = _validate_airflow_dags(root / "dags", checks, errors)
    _validate_compose(root / "compose.yaml", checks, errors)
    dbt_count = _validate_dbt(root / "dbt", checks, errors)
    _validate_github_ci(root / ".github" / "workflows" / "dataops-ci.yml", checks, errors)

    # SQL DDL, gobernanza RBAC y monitoreo
    sql_ddl = root / "sql" / "01_postgres_schema.sql"
    sql_mon = root / "sql" / "02_dataops_monitoring.sql"
    if sql_ddl.exists() and sql_mon.exists():
        ddl_txt = sql_ddl.read_text(encoding="utf-8")
        if "dataops_bi_readonly" in ddl_txt and "COMMENT ON TABLE" in ddl_txt:
            checks.append("postgres_ddl_and_monitoring_sql_present")
        else:
            errors.append("sql/01_postgres_schema.sql debe incluir COMMENT ON TABLE y rol RBAC dataops_bi_readonly.")
    else:
        errors.append("Faltan sql/01_postgres_schema.sql o sql/02_dataops_monitoring.sql.")

    # Containerfile rootless (+ imagen Airflow con dbt-postgres y psycopg)
    cf = root / "Containerfile"
    cf_airflow = root / "Containerfile.airflow"
    if (
        cf.exists()
        and "USER appuser" in cf.read_text(encoding="utf-8")
        and cf_airflow.exists()
        and "dbt-postgres" in cf_airflow.read_text(encoding="utf-8")
        and "USER airflow" in cf_airflow.read_text(encoding="utf-8")
    ):
        checks.append("containerfile_rootless_appuser")
    else:
        errors.append("Containerfile o Containerfile.airflow faltante/incompleto (requiere USER appuser y dbt-postgres).")

    # Script PowerShell protegido CWE-78
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Faltan scripts de despliegue o falta [ValidatePattern] (CWE-78).")

    # Manual operativo
    runbook = root / "docs" / "OPERATIONAL_RUNBOOK.md"
    if runbook.exists() and "backfill" in runbook.read_text(encoding="utf-8").lower():
        checks.append("operational_runbook_present")
    else:
        errors.append("Falta manual operativo docs/OPERATIONAL_RUNBOOK.md con recuperación y backfills.")

    # .env.example sin secretos reales
    env_ex = root / ".env.example"
    if env_ex.exists():
        env_raw = env_ex.read_text(encoding="utf-8")
        if HARDCODED_SECRET_RE.search(env_raw):
            errors.append(".env.example contiene posibles credenciales reales en lugar de placeholders.")
        else:
            checks.append("env_example_zero_real_secrets")
    else:
        errors.append("Falta .env.example.")

    # Escaneo global línea por línea de secretos hardcodeados en src/ y sql/ (sin bypass por getenv en otra línea)
    secret_files: list[str] = []
    for folder in ("src", "sql"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".py", ".sql", ".yml", ".yaml"}:
                lines = f.read_text(encoding="utf-8").splitlines()
                if any(HARDCODED_SECRET_RE.search(ln) and "getenv" not in ln for ln in lines):
                    secret_files.append(f.relative_to(root).as_posix())
    if secret_files:
        errors.append(f"Posibles secretos hardcodeados detectados en: {secret_files}")
    else:
        checks.append("zero_hardcoded_secrets_repo")

    return DataOpsValidationReport(
        passed=len(errors) == 0,
        checks_passed=checks,
        errors=errors,
        dags_checked=dags_count,
        dbt_models_checked=dbt_count,
    )
