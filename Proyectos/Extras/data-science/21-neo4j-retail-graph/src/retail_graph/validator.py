"""Validador estático de arquitectura, Cypher/GDS, Compose Neo4j 5, PII y OWASP para Proyecto 21."""

from __future__ import annotations

import ast
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

HARDCODED_SECRET_RE = re.compile(
    r"""(?i)(api_key|password|secret|token|neo4j_auth)\s*[:=]\s*['"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{8,}['"]"""
)
REAL_EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@(?!retail-graph\.example|users\.noreply\.github\.com)[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


@dataclass(frozen=True)
class GraphValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]


def validate_graph_artifacts(project_root: Path) -> GraphValidationReport:
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    # 1. Constraints Cypher Neo4j 5
    c1 = root / "cypher" / "01_constraints_and_indexes.cypher"
    if c1.exists():
        t1 = c1.read_text(encoding="utf-8")
        if all(k in t1 for k in ("CREATE CONSTRAINT", "Customer", "Order", "Product", "IS UNIQUE")):
            checks.append("cypher_constraints_and_indexes_valid")
        else:
            errors.append("cypher/01_constraints_and_indexes.cypher incompleto.")
    else:
        errors.append("Falta cypher/01_constraints_and_indexes.cypher")

    # 2. Carga parametrizada UNWIND $rows + MERGE + CO_PURCHASED
    c2 = root / "cypher" / "02_load_retail_graph.cypher"
    if c2.exists():
        t2 = c2.read_text(encoding="utf-8")
        if all(k in t2 for k in ("UNWIND $rows", "MERGE (c:Customer", "email_sha256", "CO_PURCHASED", "$min_support")):
            checks.append("cypher_parameterized_merge_and_copurchase")
        else:
            errors.append("cypher/02_load_retail_graph.cypher sin UNWIND $rows, email_sha256 o CO_PURCHASED.")
    else:
        errors.append("Falta cypher/02_load_retail_graph.cypher")

    # 3. Neo4j GDS 2.x (proyección moderna gds.graph.project + Jaccard + Louvain + PageRank + idempotencia)
    c3 = root / "cypher" / "03_gds_similarity_louvain.cypher"
    if c3.exists():
        t3 = c3.read_text(encoding="utf-8")
        if (
            all(
                k in t3
                for k in (
                    "gds.graph.project(",
                    "similarityMetric: 'JACCARD'",
                    "gds.nodeSimilarity.write",
                    "gds.louvain.write",
                    "gds.pageRank.write",
                    "DELETE old_sim",
                )
            )
            and "gds.graph.project.cypher" not in t3
        ):
            checks.append("cypher_gds_jaccard_louvain_pagerank_present")
        else:
            errors.append("cypher/03_gds_similarity_louvain.cypher incompleto o usa gds.graph.project.cypher deprecado.")
    else:
        errors.append("Falta cypher/03_gds_similarity_louvain.cypher")

    # 4. Consultas de recomendación híbrida explicable (dedup pares + cross-sell + fallback)
    c4 = root / "cypher" / "04_recommendations_and_bi.cypher"
    if c4.exists():
        t4 = c4.read_text(encoding="utf-8")
        if all(
            k in t4
            for k in (
                "$customer_id",
                "SIMILAR_TO",
                "WITH DISTINCT",
                "WHERE NOT",
                "LIMIT $top_k",
                "copurchase_cross_sell",
                "pagerank_popular_hub",
            )
        ):
            checks.append("cypher_explainable_recommendations_valid")
        else:
            errors.append("cypher/04_recommendations_and_bi.cypher incompleto (WITH DISTINCT / fallback híbrido).")
    else:
        errors.append("Falta cypher/04_recommendations_and_bi.cypher")

    # 5. Compose Neo4j 5 endurecido OWASP A05 (cap_drop ALL + mínimas caps de init para drop a UID 7474)
    compose = root / "compose.yaml"
    if compose.exists():
        craw = compose.read_text(encoding="utf-8")
        cdata = yaml.safe_load(craw)
        if (
            isinstance(cdata, dict)
            and all(
                m in craw
                for m in (
                    "docker.io/library/neo4j:5.",
                    "127.0.0.1:7474:7474",
                    "127.0.0.1:7687:7687",
                    "no-new-privileges:true",
                    "cap_drop",
                    "cap_add",
                    "CHOWN",
                    "SETUID",
                    "graph-data-science",
                    "${NEO4J_AUTH:?",
                )
            )
        ):
            checks.append("compose_neo4j5_gds_hardened_owasp_a05")
        else:
            errors.append("compose.yaml sin endurecimiento OWASP A05 (cap_drop/cap_add) o plugin GDS.")
    else:
        errors.append("Falta compose.yaml")

    # 6. Containerfile rootless OCI
    cf = root / "Containerfile"
    if cf.exists():
        cft = cf.read_text(encoding="utf-8")
        if "USER appuser" in cft and "COPY cypher" in cft and "docker.io/library/python:" in cft:
            checks.append("containerfile_rootless_appuser")
        else:
            errors.append("Containerfile sin USER appuser, imagen FQDN o COPY cypher.")
    else:
        errors.append("Falta Containerfile")

    # 7. Deploy script PowerShell protegido CWE-78
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Falta script PowerShell con [ValidatePattern] (CWE-78).")

    # 8. Documentación del modelo de grafo y algoritmos
    doc = root / "docs" / "GRAPH_DATA_MODEL.md"
    if doc.exists():
        dt = doc.read_text(encoding="utf-8").lower()
        if all(k in dt for k in ("jaccard", "louvain", "pagerank", "cwe-943", "sha-256")):
            checks.append("graph_data_model_docs_complete")
        else:
            errors.append("docs/GRAPH_DATA_MODEL.md incompleto.")
    else:
        errors.append("Falta docs/GRAPH_DATA_MODEL.md")

    # 9. Sintaxis AST de todos los módulos Python
    ast_errors: list[str] = []
    for pyf in sorted((root / "src").rglob("*.py")):
        try:
            ast.parse(pyf.read_text(encoding="utf-8"), filename=str(pyf))
        except SyntaxError as exc:
            ast_errors.append(f"{pyf.name}: {exc}")
    if ast_errors:
        errors.append(f"Errores de sintaxis Python: {ast_errors}")
    else:
        checks.append("python_sources_ast_clean")

    # 10. Cero secretos hardcodeados y cero emails reales en el repo
    sec_hits: list[str] = []
    pii_hits: list[str] = []
    for folder in ("src", "cypher", "scripts", "docs"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".py", ".cypher", ".ps1", ".md", ".yml", ".yaml"}:
                txt = f.read_text(encoding="utf-8")
                if any(HARDCODED_SECRET_RE.search(ln) and "getenv" not in ln for ln in txt.splitlines()):
                    sec_hits.append(f.relative_to(root).as_posix())
                if REAL_EMAIL_RE.search(txt):
                    pii_hits.append(f.relative_to(root).as_posix())
    if sec_hits:
        errors.append(f"Posibles secretos hardcodeados en: {sec_hits}")
    elif pii_hits:
        errors.append(f"Posibles emails reales (PII) en: {pii_hits}")
    else:
        checks.append("zero_hardcoded_secrets_and_pii_clean")

    return GraphValidationReport(passed=len(errors) == 0, checks_passed=checks, errors=errors)
