"""Validador integral de gobierno de datos empresarial (13 controles: catálogo, GE, linaje, cloud y OWASP)."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

from .lineage import LineageCycleError, load_lineage_graph

SECRET_RE = re.compile(
    r"""(?i)(api_key|password|secret|token|client_secret)\s*[:=]\s*['"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{10,}['"]"""
)
REQUIRED_DATASET_FIELDS = ("dataset_id", "owner", "steward", "description", "classification", "retention_days")


@dataclass(frozen=True)
class GovernanceValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]
    datasets_audited: int
    glossary_terms: int


def validate_governance_artifacts(project_root: Path) -> GovernanceValidationReport:
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    # 1. Inventario de datasets completo (propietario, steward, descripción, clasificación, retención)
    inv_path = root / "catalog" / "datasets_inventory.yaml"
    datasets: list[dict] = []
    if inv_path.exists():
        inv = yaml.safe_load(inv_path.read_text(encoding="utf-8")) or {}
        datasets = inv.get("datasets", [])
        incomplete = [
            d.get("dataset_id", "?")
            for d in datasets
            if any(not d.get(k) for k in REQUIRED_DATASET_FIELDS)
        ]
        if len(datasets) >= 4 and not incomplete:
            checks.append("catalog_inventory_complete_ownership_and_classification")
        else:
            errors.append(f"Inventario incompleto: total={len(datasets)}, faltantes={incomplete}")
    else:
        errors.append("Falta catalog/datasets_inventory.yaml")

    # 2. Glosario de negocio + integridad referencial desde datasets_inventory.yaml
    gloss_path = root / "catalog" / "business_glossary.yaml"
    terms: list[dict] = []
    if gloss_path.exists():
        g = yaml.safe_load(gloss_path.read_text(encoding="utf-8")) or {}
        terms = g.get("terms", [])
        defined_terms = {str(t.get("term", "")) for t in terms}
        orphan_terms = sorted(
            {
                str(gt)
                for d in datasets
                for gt in d.get("glossary_terms", [])
                if str(gt) not in defined_terms
            }
        )
        if len(terms) >= 5 and not orphan_terms:
            checks.append("business_glossary_complete")
        else:
            errors.append(f"Glosario insuficiente o términos huérfanos: total={len(terms)}, huérfanos={orphan_terms}")
    else:
        errors.append("Falta catalog/business_glossary.yaml")

    # 3. Suites Great Expectations cubriendo 100% de los datasets inventariados
    suites_path = root / "expectations" / "enterprise_suites.yaml"
    if suites_path.exists():
        s = (yaml.safe_load(suites_path.read_text(encoding="utf-8")) or {}).get("suites", {})
        ds_ids = {d["dataset_id"] for d in datasets if "dataset_id" in d}
        missing_suites = sorted(ds_ids - set(s.keys()))
        if not missing_suites and len(s) >= 4:
            checks.append("great_expectations_100pct_dataset_coverage")
        else:
            errors.append(f"Datasets sin suite Great Expectations: {missing_suites}")
    else:
        errors.append("Falta expectations/enterprise_suites.yaml")

    # 4. Grafo de linaje acíclico con mapeo de columnas e integridad referencial
    lin_path = root / "catalog" / "lineage_graph.yaml"
    if lin_path.exists():
        try:
            graph = load_lineage_graph(lin_path)
            inv_ids = {str(d["dataset_id"]).lower() for d in datasets if "dataset_id" in d}
            unknown_nodes = sorted(
                {n for e in graph.edges for n in (e.upstream_dataset, e.downstream_dataset) if n not in inv_ids}
            )
            if len(graph.edges) >= 3 and all(len(e.column_mappings) >= 1 for e in graph.edges) and not unknown_nodes:
                checks.append("lineage_dag_acyclic_with_column_mappings")
            else:
                errors.append(f"Linaje insuficiente o nodos fuera de inventario: {unknown_nodes}")
        except LineageCycleError as exc:
            errors.append(f"Ciclo en grafo de linaje: {exc}")
    else:
        errors.append("Falta catalog/lineage_graph.yaml")

    # 5. Matriz RBAC Deny-by-Default + cumplimiento estricto de políticas de clasificación y retención
    acc_path = root / "policies" / "access_matrix.yaml"
    pol_path = root / "policies" / "governance_policies.yaml"
    if acc_path.exists() and pol_path.exists():
        acc = yaml.safe_load(acc_path.read_text(encoding="utf-8")) or {}
        pol = yaml.safe_load(pol_path.read_text(encoding="utf-8")) or {}
        pol_classes = pol.get("classifications", {})
        ret_breaches = [
            d.get("dataset_id", "?")
            for d in datasets
            if d.get("classification") not in pol_classes
            or int(d.get("retention_days", 0)) > int(pol_classes[d["classification"]]["max_retention_days"])
        ]
        if acc.get("default_decision") == "DENY" and len(acc.get("roles", {})) >= 4 and pol_classes and not ret_breaches:
            checks.append("rbac_deny_by_default_and_retention_policies")
        else:
            errors.append(
                f"Políticas RBAC/retención inválidas (default={acc.get('default_decision')}, breaches={ret_breaches})."
            )
    else:
        errors.append("Faltan policies/access_matrix.yaml o policies/governance_policies.yaml")

    # 6. Blueprints multi-plataforma: Unity Catalog, Microsoft Purview, GCP Dataplex, dbt
    uc = root / "platforms" / "unity_catalog_grants.sql"
    pv = root / "platforms" / "purview_classification.json"
    dp = root / "platforms" / "dataplex_dq_spec.yaml"
    dbt_s = root / "dbt" / "models" / "schema.yml"
    if uc.exists():
        uc_txt = uc.read_text(encoding="utf-8")
        all_pii_cols = [c for d in datasets for c in d.get("pii_columns", [])]
        unmasked_pii = [c for c in all_pii_cols if f"COLUMN {c} SET MASK" not in uc_txt]
        if (
            "CREATE TABLE IF NOT EXISTS" in uc_txt
            and "etl_service_principals" in uc_txt
            and "SET MASK" in uc_txt
            and "GRANT" in uc_txt
            and not unmasked_pii
        ):
            checks.append("unity_catalog_dynamic_masking_and_rbac_blueprint")
        else:
            errors.append(f"platforms/unity_catalog_grants.sql incompleto o PII sin máscara: {unmasked_pii}")
    else:
        errors.append("Falta platforms/unity_catalog_grants.sql")

    if pv.exists():
        try:
            pobj = json.loads(pv.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            errors.append(f"platforms/purview_classification.json inválido o demasiado profundo (CWE-674): {type(exc).__name__}")
            pobj = {}
        if pobj:
            if pobj.get("sensitivity_labels") and pobj.get("collections_rbac"):
                checks.append("microsoft_purview_classification_blueprint")
            else:
                errors.append("platforms/purview_classification.json incompleto.")
    else:
        errors.append("Falta platforms/purview_classification.json")

    if dp.exists() and "DataQualitySpec" in dp.read_text(encoding="utf-8"):
        checks.append("gcp_dataplex_auto_dq_blueprint")
    else:
        errors.append("Falta platforms/dataplex_dq_spec.yaml válido.")

    dbt_prof = root / "dbt" / "profiles.yml"
    dbt_models_dir = root / "dbt" / "models"
    if dbt_s.exists() and dbt_prof.exists() and "classification:" in dbt_s.read_text(encoding="utf-8"):
        dbt_doc = yaml.safe_load(dbt_s.read_text(encoding="utf-8")) or {}
        declared_models = [str(m.get("name", "")) for m in (dbt_doc.get("models") or []) if m.get("name")]
        missing_sql = [m for m in declared_models if not (dbt_models_dir / f"{m}.sql").exists()]
        prof_txt = dbt_prof.read_text(encoding="utf-8")
        if not missing_sql and "env_var(" in prof_txt and not SECRET_RE.search(prof_txt):
            checks.append("dbt_governance_meta_and_tests_present")
        else:
            errors.append(
                f"Proyecto dbt incompleto: modelos sin .sql={missing_sql}, env_var_en_profiles={'env_var(' in prof_txt}."
            )
    else:
        errors.append("Falta dbt/models/schema.yml o dbt/profiles.yml con metadatos de gobierno.")

    # 7. Documentación de políticas + Containerfile rootless + Deploy script CWE-78
    doc_p = root / "docs" / "GOVERNANCE_POLICIES.md"
    cf_p = root / "Containerfile"
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if doc_p.exists() and "retención" in doc_p.read_text(encoding="utf-8").lower():
        checks.append("governance_policies_doc_complete")
    else:
        errors.append("Falta docs/GOVERNANCE_POLICIES.md")

    if cf_p.exists() and "USER appuser" in cf_p.read_text(encoding="utf-8"):
        checks.append("containerfile_rootless_appuser")
    else:
        errors.append("Containerfile sin USER appuser.")

    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Falta script PowerShell con [ValidatePattern] (CWE-78).")

    # 8. Cero secretos hardcodeados línea por línea en todo el proyecto (sin bypass por getenv en otra línea)
    leaks: list[str] = []
    for folder in ("src", "catalog", "expectations", "policies", "platforms", "dbt"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".py", ".yaml", ".yml", ".json", ".sql"}:
                lines = f.read_text(encoding="utf-8").splitlines()
                if any(SECRET_RE.search(ln) and "getenv" not in ln for ln in lines):
                    leaks.append(f.relative_to(root).as_posix())
    if leaks:
        errors.append(f"Posibles secretos hardcodeados detectados en: {leaks}")
    else:
        checks.append("zero_hardcoded_secrets_repo")

    return GovernanceValidationReport(
        passed=len(errors) == 0,
        checks_passed=checks,
        errors=errors,
        datasets_audited=len(datasets),
        glossary_terms=len(terms),
    )
