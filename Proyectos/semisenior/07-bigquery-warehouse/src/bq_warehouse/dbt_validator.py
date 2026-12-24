"""Validador estático del proyecto dbt-bigquery, grafo DAG, optimizaciones SQL y controles OWASP."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

REF_RE = re.compile(r"""\{\{\s*ref\(\s*['"]([a-zA-Z0-9_]+)['"]\s*\)\s*\}\}""")
SOURCE_RE = re.compile(
    r"""\{\{\s*source\(\s*['"]([a-zA-Z0-9_]+)['"]\s*,\s*['"]([a-zA-Z0-9_]+)['"]\s*\)\s*\}\}"""
)
CONFIG_RE = re.compile(r"\{\{\s*config\s*\(", re.DOTALL)
SELECT_STAR_RE = re.compile(r"(?i)\bSELECT\s+\*\s+FROM\b")
IN_SUBQUERY_RE = re.compile(r"(?i)\bWHERE\b[^\n;]*\bIN\s*\(\s*SELECT\b")
SECRET_LEAK_RE = re.compile(
    r'(?i)(private_key_id|-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|ya29\.[A-Za-z0-9_-]{10,}|'
    r'AIza[0-9A-Za-z_-]{35}|"type"\s*:\s*"service_account"|keyfile_json\s*:\s*\{|'
    r'Bearer\s+[A-Za-z0-9._-]{20,})'
)


@dataclass(frozen=True)
class DbtValidationReport:
    is_valid: bool
    models_found: tuple[str, ...]
    sources_found: tuple[str, ...]
    dag_edges: dict[str, tuple[str, ...]]
    checks_passed: tuple[str, ...]
    errors: tuple[str, ...] = field(default_factory=tuple)

    def to_mermaid(self) -> str:
        lines = ["flowchart LR"]
        for model, deps in sorted(self.dag_edges.items()):
            for dep in deps:
                dep_id = dep.replace(".", "__")
                lines.append(f'    {dep_id}["{dep}"] --> {model}["{model}"]')
        return "\n".join(lines)


def _detect_cycle(edges: dict[str, set[str]]) -> bool:
    visiting: set[str] = set()
    visited: set[str] = set()

    def dfs(node: str) -> bool:
        if node in visiting:
            return True
        if node in visited:
            return False
        visiting.add(node)
        for dep in edges.get(node, set()):
            if dep in edges and dfs(dep):
                return True
        visiting.remove(node)
        visited.add(node)
        return False

    return any(dfs(m) for m in edges)


def validate_dbt_project(dbt_dir: Path, sql_dir: Path | None = None) -> DbtValidationReport:
    """Valida configuración dbt, profiles.yml (OWASP A02), DAG, tests y optimizaciones BigQuery."""
    errors: list[str] = []
    checks: list[str] = []

    project_yml = dbt_dir / "dbt_project.yml"
    profiles_yml = dbt_dir / "profiles.yml"
    models_dir = dbt_dir / "models"
    tests_dir = dbt_dir / "tests"

    if not project_yml.exists():
        errors.append("Falta dbt/dbt_project.yml")
    if not profiles_yml.exists():
        errors.append("Falta dbt/profiles.yml")
    if not models_dir.exists():
        errors.append("Falta directorio dbt/models/")

    if errors:
        return DbtValidationReport(False, (), (), {}, (), tuple(errors))

    proj_cfg = yaml.safe_load(project_yml.read_text(encoding="utf-8")) or {}
    prof_text = profiles_yml.read_text(encoding="utf-8")
    prof_cfg = yaml.safe_load(prof_text) or {}

    profile_name = proj_cfg.get("profile")
    if not profile_name or profile_name not in prof_cfg:
        errors.append(f"El profile '{profile_name}' de dbt_project.yml no existe en profiles.yml.")
    else:
        outputs = prof_cfg[profile_name].get("outputs", {})
        for target_name, target_cfg in outputs.items():
            if target_cfg.get("type") != "bigquery":
                errors.append(f"Target '{target_name}' debe usar type: bigquery.")
            if target_cfg.get("method") not in {"oauth", "oauth-secrets"}:
                errors.append(
                    f"Target '{target_name}' debe autenticar vía method: oauth (OWASP A02, sin keyfile local)."
                )
            if "keyfile" in target_cfg or "keyfile_json" in target_cfg:
                errors.append(f"Target '{target_name}' no debe incrustar keyfile/keyfile_json.")
            if "timeout_seconds" in target_cfg:
                errors.append(
                    f"Target '{target_name}' usa timeout_seconds (deprecado en dbt-bigquery); usar job_execution_timeout_seconds."
                )
            if "job_execution_timeout_seconds" not in target_cfg:
                errors.append(
                    f"Target '{target_name}' debe definir job_execution_timeout_seconds."
                )
        checks.append("profiles_oauth_no_secrets")

    # Escaneo anti-secretos en YAML y SQL del proyecto dbt y sql/
    scan_files = list(dbt_dir.rglob("*.yml")) + list(dbt_dir.rglob("*.sql"))
    if sql_dir and sql_dir.exists():
        scan_files.extend(sql_dir.rglob("*.sql"))
    for artifact in scan_files:
        content = artifact.read_text(encoding="utf-8")
        if SECRET_LEAK_RE.search(content):
            errors.append(f"Posible credencial GCP hardcodeada en '{artifact.name}' (OWASP A02).")
    checks.append("zero_hardcoded_gcp_secrets")

    # Recolectar sources declarados en sources.yml
    declared_sources: set[str] = set()
    for yml_path in sorted(models_dir.rglob("*.yml")):
        data = yaml.safe_load(yml_path.read_text(encoding="utf-8")) or {}
        for src in data.get("sources", []) or []:
            src_name = src.get("name", "")
            for tbl in src.get("tables", []) or []:
                tbl_name = tbl.get("name", "")
                declared_sources.add(f"{src_name}.{tbl_name}")
                if tbl_name == "raw_orders":
                    loaded_at = str((tbl.get("config") or {}).get("loaded_at_field") or tbl.get("loaded_at_field", ""))
                    if "SAFE_CAST(" not in loaded_at or "AS TIMESTAMP" not in loaded_at:
                        errors.append(
                            "sources.yml: raw_orders.loaded_at_field debe usar SAFE_CAST(updated_at AS TIMESTAMP) porque raw_orders carga columnas STRING."
                        )

    # Recolectar modelos SQL y dependencias
    model_files = {p.stem: p for p in sorted(models_dir.rglob("*.sql"))}
    dag_edges: dict[str, set[str]] = {}
    for model_name, sql_path in model_files.items():
        sql_text = sql_path.read_text(encoding="utf-8")
        if not CONFIG_RE.search(sql_text):
            errors.append(f"Modelo '{model_name}' carece de bloque obligatorio {{ config(...) }}.")
        if SELECT_STAR_RE.search(sql_text):
            errors.append(
                "Modelo '{}' usa SELECT *; aplicar column pruning (bigquery-sql).".format(model_name)
            )
        if IN_SUBQUERY_RE.search(sql_text):
            errors.append(
                "Modelo '{}' usa WHERE ... IN (SELECT ...); reescribir con EXISTS.".format(model_name)
            )

        deps: set[str] = set()
        for ref_model in REF_RE.findall(sql_text):
            if ref_model not in model_files:
                errors.append(f"Modelo '{model_name}' referencia ref('{ref_model}') inexistente.")
            deps.add(ref_model)
        for src_name, tbl_name in SOURCE_RE.findall(sql_text):
            fq_src = f"{src_name}.{tbl_name}"
            if fq_src not in declared_sources:
                errors.append(
                    f"Modelo '{model_name}' referencia source('{src_name}', '{tbl_name}') no declarado."
                )
            deps.add(fq_src)
        dag_edges[model_name] = deps

    if _detect_cycle(dag_edges):
        errors.append("Se detectó un ciclo en el grafo DAG de modelos dbt.")
    else:
        checks.append("dag_acyclic_and_resolved")

    if not (dbt_dir / "macros" / "generate_schema_name.sql").exists():
        errors.append(
            "Falta dbt/macros/generate_schema_name.sql (sin él dbt concatena target.schema + custom_schema)."
        )
    else:
        checks.append("custom_schema_macro_present")

    # Verificar protección NaN/Inf y SAFE_CAST TIMESTAMP en modelos staging numéricos
    for stg_name in ("stg_orders", "stg_products"):
        stg_path = model_files.get(stg_name)
        if stg_path:
            stg_sql = stg_path.read_text(encoding="utf-8")
            if "IS_NAN(" not in stg_sql or "IS_INF(" not in stg_sql:
                errors.append(f"Modelo '{stg_name}' debe validar NOT IS_NAN(...) y NOT IS_INF(...) en FLOAT64.")
            if stg_name == "stg_orders" and "SAFE_CAST(updated_at AS TIMESTAMP)" not in stg_sql:
                errors.append("Modelo 'stg_orders' debe incluir SAFE_CAST(updated_at AS TIMESTAMP) antes de PARSE_TIMESTAMP.")
    if "stg_orders" in model_files and "stg_products" in model_files:
        checks.append("staging_nan_inf_and_timestamp_safe")

    # Verificar requerimientos específicos de fct_orders (incremental + merge + partition_by + cluster_by)
    fct_path = model_files.get("fct_orders")
    if not fct_path:
        errors.append("Falta modelo incremental obligatorio 'fct_orders'.")
    else:
        fct_sql = fct_path.read_text(encoding="utf-8")
        for req_token in ("incremental", "merge", "partition_by", "cluster_by", "is_incremental()"):
            if req_token not in fct_sql:
                errors.append(f"Modelo 'fct_orders' debe incluir '{req_token}'.")
        checks.append("incremental_partitioned_clustered_fact")

    mart_daily_path = model_files.get("mart_daily_kpis")
    if mart_daily_path and "daily_kpi_sk" not in mart_daily_path.read_text(encoding="utf-8"):
        errors.append("Modelo 'mart_daily_kpis' debe definir clave sustituta de grano 'daily_kpi_sk'.")

    # Verificar cobertura de data_tests, unit_tests y metadatos de gobernanza (owner/classification/retention_days)
    tested_models: set[str] = set()
    test_types_seen: set[str] = set()
    governed_models: set[str] = set()
    unit_test_count = 0
    for yml_path in sorted(models_dir.rglob("*.yml")):
        data = yaml.safe_load(yml_path.read_text(encoding="utf-8")) or {}
        for m in data.get("models", []) or []:
            m_name = m.get("name")
            if m_name:
                tested_models.add(m_name)
                meta = (m.get("config") or {}).get("meta") or m.get("meta") or {}
                if {"owner", "classification", "retention_days"}.issubset(meta.keys()):
                    governed_models.add(m_name)
            for col in m.get("columns", []) or []:
                for dt in col.get("data_tests", []) or col.get("tests", []) or []:
                    if isinstance(dt, str):
                        test_types_seen.add(dt)
                    elif isinstance(dt, dict):
                        test_types_seen.update(dt.keys())
        unit_test_count += len(data.get("unit_tests", []) or [])

    for required_test in ("unique", "not_null", "relationships", "accepted_values"):
        if required_test not in test_types_seen:
            errors.append(f"Falta cobertura de data_test dbt '{required_test}' en schema.yml.")
    if unit_test_count == 0:
        errors.append("Falta al menos un unit_test dbt (*_test.yml).")
    if not tests_dir.exists() or not list(tests_dir.glob("*.sql")):
        errors.append("Falta al menos un test singular SQL en dbt/tests/.")
    if len(governed_models) >= 5:
        checks.append("dbt_governance_meta_complete")
    else:
        errors.append(
            "Faltan metadatos de gobernanza (`meta`: owner, classification, retention_days) en schema.yml."
        )

    proj_models = (proj_cfg.get("models") or {}).get(profile_name or "", {})
    if isinstance(proj_models, dict) and "+labels" in proj_models:
        checks.append("bigquery_finops_governance_labels")
    else:
        errors.append("dbt_project.yml debe definir +labels para gobernanza y FinOps en BigQuery.")

    if sql_dir and (sql_dir / "01_bigquery_datasets_and_iam.sql").exists():
        iam_sql = (sql_dir / "01_bigquery_datasets_and_iam.sql").read_text(encoding="utf-8")
        iam_code = "\n".join(ln for ln in iam_sql.splitlines() if not ln.lstrip().startswith("--"))
        bi_schema_grant = re.search(
            r"(?is)GRANT\s+`?roles/bigquery\.dataViewer`?\s+ON\s+SCHEMA\s+`?[^`\s;]*marts_retail`?\s+TO\s+'group:bi-analysts@",
            iam_code,
        )
        if bi_schema_grant:
            errors.append(
                "01_bigquery_datasets_and_iam.sql no debe conceder roles/bigquery.dataViewer a nivel SCHEMA completo sobre marts_retail a bi-analysts (expone full_name PII); usar GRANT granular por tabla/vista."
            )
        if (
            "default_table_expiration_days" in iam_code
            and "labels =" in iam_code
            and "CREATE TABLE IF NOT EXISTS" in iam_code
            and "CREATE OR REPLACE VIEW" not in iam_code
            and "vw_customer_ltv_masked" in iam_code
            and "vw_customer_ltv_masked" in model_files
        ):
            checks.append("bigquery_retention_labels_and_masked_view")
        else:
            errors.append(
                "01_bigquery_datasets_and_iam.sql debe definir default_table_expiration_days, labels, tablas raw base y GRANT granular a vw_customer_ltv_masked."
            )

    if not errors:
        checks.append("dbt_tests_and_unit_tests_complete")

    return DbtValidationReport(
        is_valid=len(errors) == 0,
        models_found=tuple(sorted(model_files.keys())),
        sources_found=tuple(sorted(declared_sources)),
        dag_edges={k: tuple(sorted(v)) for k, v in sorted(dag_edges.items())},
        checks_passed=tuple(checks),
        errors=tuple(errors),
    )
