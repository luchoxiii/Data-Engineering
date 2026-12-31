"""Validador estático de arquitectura, Neo4j 5 Vector Index, JSON Schema, OWASP LLM01 y PII para Proyecto 22."""

from __future__ import annotations

import ast
import json
import re
from dataclasses import dataclass
from pathlib import Path

import yaml

HARDCODED_SECRET_RE = re.compile(
    r"""(?i)(api_key|password|secret|token|neo4j_auth)\s*[:=]\s*['"](?!replace_|change_me|\$\{|\*+)[A-Za-z0-9_/+=-]{8,}['"]"""
)
REAL_EMAIL_RE = re.compile(
    r"[A-Za-z0-9._%+-]+@(?!enterprise-graphrag\.example|users\.noreply\.github\.com)[A-Za-z0-9.-]+\.[A-Za-z]{2,}"
)


@dataclass(frozen=True)
class GraphRAGValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]


def validate_graphrag_artifacts(project_root: Path) -> GraphRAGValidationReport:
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    # 1. JSON Schema estricto de extracción KG
    schema_p = root / "schemas" / "kg_extraction_v1.schema.json"
    if schema_p.exists():
        try:
            sc = json.loads(schema_p.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, RecursionError) as exc:
            errors.append(f"JSON Schema KG inválido (CWE-674): {type(exc).__name__}")
            sc = {}
        if sc and sc.get("additionalProperties") is False and "relations" in sc.get("required", []):
            checks.append("kg_extraction_json_schema_strict")
        else:
            errors.append("schemas/kg_extraction_v1.schema.json debe exigir additionalProperties=false y relations.")
    else:
        errors.append("Falta schemas/kg_extraction_v1.schema.json")

    # 2. Neo4j 5 Vector Index + Constraints Cypher
    c1 = root / "cypher" / "01_constraints_and_vector_index.cypher"
    if c1.exists():
        t1 = c1.read_text(encoding="utf-8")
        if all(
            k in t1
            for k in (
                "CREATE CONSTRAINT",
                "CREATE VECTOR INDEX chunk_embedding_idx",
                "vector.dimensions",
                "vector.similarity_function",
                "CREATE FULLTEXT INDEX",
                "CALL db.awaitIndexes",
            )
        ):
            checks.append("cypher_neo4j5_vector_index_and_constraints")
        else:
            errors.append("cypher/01_constraints_and_vector_index.cypher incompleto.")
    else:
        errors.append("Falta cypher/01_constraints_and_vector_index.cypher")

    # 3. Ingesta parametrizada de chunks/vectores/triples
    c2 = root / "cypher" / "02_ingest_chunks_and_kg.cypher"
    if c2.exists():
        t2 = c2.read_text(encoding="utf-8")
        if all(
            k in t2
            for k in (
                "UNWIND $doc_ids",
                "DETACH DELETE old_c",
                "UNWIND $chunks",
                "db.create.setNodeVectorProperty",
                "UNWIND $mentions",
                "UNWIND $triples",
                "author_sha256",
                "orphan_entities_removed",
            )
        ):
            checks.append("cypher_parameterized_vector_and_kg_ingest")
        else:
            errors.append("cypher/02_ingest_chunks_and_kg.cypher sin parámetros o setNodeVectorProperty.")
    else:
        errors.append("Falta cypher/02_ingest_chunks_and_kg.cypher")

    # 4. Retrieval híbrido Vector + Multi-Salto + Auditoría KG
    c3 = root / "cypher" / "03_hybrid_vector_graph_retrieval.cypher"
    c4 = root / "cypher" / "04_kg_audit_and_analytics.cypher"
    if (
        c3.exists()
        and c4.exists()
        and all(
            k in c3.read_text(encoding="utf-8")
            for k in (
                "db.index.vector.queryNodes",
                "score * 2.0 - 1.0",
                "$query_embedding",
                "RELATED_TO*1..3",
                "allowed_chunk_ids",
                "seed <> neighbor",
                "WHERE seed <> neighbor",
                "ALL(r IN rels WHERE r.source_chunk_id IN allowed_chunk_ids)",
                "ev:Chunk",
                "hop_distance",
                "source_chunk_id",
            )
        )
        and "OPTIONAL MATCH (ev:Chunk" not in c3.read_text(encoding="utf-8")
        and all(k in c4.read_text(encoding="utf-8") for k in ("COUNT {", "AS mentions", "orphan_chunk_id"))
    ):
        checks.append("cypher_hybrid_multihop_retrieval_and_audit")
    else:
        errors.append("cypher/03 o 04 incompletos (queryNodes / RELATED_TO*1..2 / auditoría).")

    # 5. Compose Neo4j 5.26 endurecido OWASP A05 (cap_drop ALL + mínimas caps de init para drop a UID 7474)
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
                    "${NEO4J_AUTH:?",
                    "NEO4J_server_bolt_listen__address",
                    "NEO4J_server_http_listen__address",
                    "curl -fsS",
                )
            )
            and "NEO4J_dbms_connector_" not in craw
        ):
            checks.append("compose_neo4j5_vector_hardened_owasp_a05")
        else:
            errors.append("compose.yaml sin endurecimiento OWASP A05 (cap_drop/cap_add).")
    else:
        errors.append("Falta compose.yaml")

    # 6. Containerfile rootless OCI (copia cypher y schemas)
    cf = root / "Containerfile"
    if cf.exists():
        cft = cf.read_text(encoding="utf-8")
        if all(k in cft for k in ("USER appuser", "COPY cypher", "COPY schemas", "docker.io/library/python:")):
            checks.append("containerfile_rootless_appuser")
        else:
            errors.append("Containerfile sin USER appuser, COPY cypher/schemas o imagen FQDN.")
    else:
        errors.append("Falta Containerfile")

    # 7. Script PowerShell protegido CWE-78
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Falta script PowerShell con [ValidatePattern] (CWE-78).")

    # 8. Documentación de arquitectura y controles OWASP LLM01
    doc = root / "docs" / "GRAPHRAG_ARCHITECTURE.md"
    if doc.exists():
        dt = doc.read_text(encoding="utf-8").lower()
        if all(k in dt for k in ("graphrag", "vector", "multi-salto", "llm01", "cwe-943")):
            checks.append("graphrag_architecture_docs_complete")
        else:
            errors.append("docs/GRAPHRAG_ARCHITECTURE.md incompleto.")
    else:
        errors.append("Falta docs/GRAPHRAG_ARCHITECTURE.md")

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

    # 10. Cero secretos hardcodeados y cero emails reales PII
    sec_hits: list[str] = []
    pii_hits: list[str] = []
    for folder in ("src", "cypher", "schemas", "scripts", "docs"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".py", ".cypher", ".json", ".ps1", ".md", ".yml", ".yaml"}:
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

    return GraphRAGValidationReport(passed=len(errors) == 0, checks_passed=checks, errors=errors)
