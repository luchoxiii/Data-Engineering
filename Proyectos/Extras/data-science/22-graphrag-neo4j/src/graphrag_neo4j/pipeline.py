"""Orquestador y CLI `graphrag-neo4j` (Ingesta KG validada, Neo4j 5 Vector Index, Q&A con citas y evaluación)."""

from __future__ import annotations

import argparse
import csv
import dataclasses
import json
import sqlite3
import sys
import time
import uuid
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import GraphRAGConfig, load_config
from .corpus import SourceDocument, build_enterprise_corpus
from .embeddings import build_embedder
from .evaluator import BenchmarkSummary, evaluate_vector_vs_hybrid
from .extractor import QuarantineItem, extract_validated_kg
from .graphrag_engine import InMemoryGraphRAGStore
from .logger import get_logger
from .neo4j_adapter import Neo4jGraphRAGAdapter
from .security import rust_acceleration_status, safe_subpath, sanitize_csv_values_batch
from .synthesizer import GroundedAnswer, synthesize_grounded_answer
from .validator import validate_graphrag_artifacts

logger = get_logger(__name__)

AUDIT_SCHEMA = """
CREATE TABLE IF NOT EXISTS graphrag_runs (
    run_id TEXT PRIMARY KEY,
    started_utc TEXT NOT NULL,
    graphrag_mode TEXT NOT NULL,
    embedding_mode TEXT NOT NULL,
    documents_ingested INTEGER NOT NULL,
    chunks_indexed INTEGER NOT NULL,
    entities_count INTEGER NOT NULL,
    relations_count INTEGER NOT NULL,
    quarantined_docs INTEGER NOT NULL,
    vector_recall_pct REAL NOT NULL,
    hybrid_recall_pct REAL NOT NULL,
    hybrid_multihop_pct REAL NOT NULL,
    avg_faithfulness_pct REAL NOT NULL,
    elapsed_ms REAL NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_graphrag_runs_immutable_update
BEFORE UPDATE ON graphrag_runs
BEGIN
    SELECT RAISE(ABORT, 'Bitácora de auditoría graphrag_runs es inmutable (UPDATE prohibido)');
END;

CREATE TRIGGER IF NOT EXISTS trg_graphrag_runs_immutable_delete
BEFORE DELETE ON graphrag_runs
BEGIN
    SELECT RAISE(ABORT, 'Bitácora de auditoría graphrag_runs es inmutable (DELETE prohibido)');
END;
"""

DEFAULT_DEMO_QUERY = (
    "¿Qué equipo es dueño de la política que gobierna el almacén donde escribe Payments Stream Service?"
)


@dataclass(frozen=True)
class GraphRAGPipelineReport:
    run_id: str
    graphrag_mode: str
    embedding_mode: str
    llm_mode: str
    graph_counts: dict[str, int]
    duplicates_skipped: int
    quarantined_docs: int
    qa_answer: dict[str, Any]
    evaluation: dict[str, Any] | None
    elapsed_ms: float
    rust_acceleration: dict[str, bool] = field(default_factory=rust_acceleration_status)


def _open_audit_db(db_path: Path) -> sqlite3.Connection:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(db_path, timeout=30.0)
    conn.execute("PRAGMA journal_mode = WAL;")
    conn.execute("PRAGMA busy_timeout = 10000;")
    return conn


def _write_sanitized_csv(out_path: Path, fieldnames: list[str], rows: list[dict[str, Any]]) -> Path:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    safe_cols = {col: sanitize_csv_values_batch([str(r.get(col, "")) for r in rows]) for col in fieldnames}
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        if rows:
            writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def _export_quarantine(items: list[QuarantineItem], quarantine_dir: Path) -> Path | None:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = safe_subpath(quarantine_dir, "graphrag_quarantine.csv")
    if not items:
        if out_path.exists():
            out_path.unlink()
        return None
    seen: set[tuple[str, str, str]] = set()
    unique_rows: list[dict[str, Any]] = []
    for item in items:
        sig = (item.doc_id, item.error_reason, item.redacted_snippet)
        if sig not in seen:
            seen.add(sig)
            unique_rows.append(dataclasses.asdict(item))
    return _write_sanitized_csv(
        out_path,
        ["doc_id", "error_reason", "redacted_snippet"],
        unique_rows,
    )


def run_graphrag_pipeline(
    config: GraphRAGConfig,
    *,
    query: str | None = None,
    documents: list[SourceDocument] | None = None,
    top_k: int | None = None,
    max_hops: int | None = None,
    run_evaluation: bool = True,
    role: str = "analyst",
) -> tuple[GraphRAGPipelineReport, InMemoryGraphRAGStore, GroundedAnswer, BenchmarkSummary | None]:
    """Ejecuta el pipeline completo: Guardas OWASP/PII -> Extracción KG -> Vector+KG -> Q&A con citas -> Evaluación."""
    t0 = time.perf_counter()
    run_id = str(uuid.uuid4())
    started_utc = datetime.now(timezone.utc).isoformat()
    k = top_k if top_k is not None else config.top_k_chunks
    hops = max_hops if max_hops is not None else config.max_graph_hops
    # Valida cotas estrictas de --top-k y --max-hops vía GraphRAGConfig.__post_init__ (CWE-400)
    active_cfg = dataclasses.replace(config, top_k_chunks=k, max_graph_hops=hops)
    active_query = query or DEFAULT_DEMO_QUERY

    corpus = documents if documents is not None else build_enterprise_corpus(include_malicious_samples=True)
    embedder = build_embedder(
        active_cfg.embedding_mode,
        dim=active_cfg.embedding_dim,
        model_name=active_cfg.embedding_model,
    )
    batch = extract_validated_kg(corpus, chunk_size_chars=active_cfg.chunk_size_chars)
    _export_quarantine(batch.quarantine, active_cfg.quarantine_dir)

    # Precomputar embeddings una única vez (evita doble embedding cuando GRAPHRAG_MODE=neo4j)
    chunk_embeddings = {
        ch.chunk_id: embedder.embed(f"{ch.doc_title}. {ch.text}" if ch.chunk_index == 1 else ch.text)
        for ch in batch.chunks
    }
    store = InMemoryGraphRAGStore()
    store.ingest(batch, embedder, precomputed_embeddings=chunk_embeddings)

    live_counts: dict[str, int] | None = None
    if active_cfg.graphrag_mode == "neo4j":
        adapter = Neo4jGraphRAGAdapter(active_cfg)
        try:
            adapter.apply_schema(embedding_dim=embedder.dim)
            adapter.ingest_batch(batch, embedder, precomputed_embeddings=chunk_embeddings)
            retrieval = adapter.hybrid_retrieve(
                active_query,
                embedder,
                top_k=k,
                max_hops=hops,
                min_similarity=active_cfg.min_similarity_threshold,
                role=role,
            )
            live_counts = adapter.get_graph_counts()
        finally:
            adapter.close()
    else:
        retrieval = store.hybrid_retrieve(
            active_query,
            embedder,
            top_k=k,
            max_hops=hops,
            min_similarity=active_cfg.min_similarity_threshold,
            role=role,
        )

    qa_answer = synthesize_grounded_answer(retrieval, active_cfg)
    eval_summary: BenchmarkSummary | None = None
    if run_evaluation:
        # El benchmark comparativo siempre corre en modo determinístico local (evita llamadas LLM externas involuntarias)
        eval_cfg = dataclasses.replace(active_cfg, llm_mode="grounded_extractive")
        eval_summary = evaluate_vector_vs_hybrid(store, embedder, eval_cfg)

    counts = live_counts if live_counts is not None else store.summary_counts()
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    active_cfg.export_dir.mkdir(parents=True, exist_ok=True)
    if eval_summary is not None:
        _write_sanitized_csv(
            safe_subpath(active_cfg.export_dir, "evaluation_report.csv"),
            [
                "case_id",
                "query_type",
                "vector_only_hit",
                "hybrid_graphrag_hit",
                "vector_only_chunk_hit",
                "vector_only_entity_hit",
                "hybrid_graphrag_chunk_hit",
                "hybrid_graphrag_entity_hit",
                "vector_only_rr",
                "hybrid_graphrag_rr",
                "hybrid_faithfulness_pct",
                "hybrid_citations_count",
                "hybrid_status",
            ],
            [dataclasses.asdict(r) for r in eval_summary.case_results],
        )
    _write_sanitized_csv(
        safe_subpath(active_cfg.export_dir, "kg_triples.csv"),
        ["source_id", "relation_type", "target_id", "confidence", "source_chunk_id"],
        [dataclasses.asdict(rel) for rel in batch.relations],
    )

    report = GraphRAGPipelineReport(
        run_id=run_id,
        graphrag_mode=active_cfg.graphrag_mode,
        embedding_mode=active_cfg.embedding_mode,
        llm_mode=active_cfg.llm_mode,
        graph_counts=counts,
        duplicates_skipped=batch.duplicates_skipped,
        quarantined_docs=len(batch.quarantine),
        qa_answer=dataclasses.asdict(qa_answer),
        evaluation=dataclasses.asdict(eval_summary) if eval_summary is not None else None,
        elapsed_ms=elapsed_ms,
    )
    safe_subpath(active_cfg.export_dir, "graphrag_summary.json").write_text(
        json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    with closing(_open_audit_db(active_cfg.audit_db_path)) as conn:
        conn.executescript(AUDIT_SCHEMA)
        conn.execute(
            """
            INSERT INTO graphrag_runs (
                run_id, started_utc, graphrag_mode, embedding_mode, documents_ingested,
                chunks_indexed, entities_count, relations_count, quarantined_docs,
                vector_recall_pct, hybrid_recall_pct, hybrid_multihop_pct,
                avg_faithfulness_pct, elapsed_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                started_utc,
                active_cfg.graphrag_mode,
                active_cfg.embedding_mode,
                counts["documents"],
                counts["chunks"],
                counts["entities"],
                counts["relations"],
                len(batch.quarantine),
                eval_summary.vector_only_recall_pct if eval_summary else 0.0,
                eval_summary.hybrid_graphrag_recall_pct if eval_summary else 0.0,
                eval_summary.hybrid_graphrag_multihop_pct if eval_summary else 0.0,
                eval_summary.avg_faithfulness_pct if eval_summary else qa_answer.faithfulness_pct,
                elapsed_ms,
            ),
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    logger.info(
        "Hybrid GraphRAG OK | modo=%s | docs=%d chunks=%d entidades=%d triples=%d dup=%d cuarentena=%d | "
        "MultiHop Vector=%.1f%% vs Hybrid=%.1f%% | Faithfulness=%.1f%% | %.1fms",
        active_cfg.graphrag_mode,
        counts["documents"],
        counts["chunks"],
        counts["entities"],
        counts["relations"],
        batch.duplicates_skipped,
        len(batch.quarantine),
        eval_summary.vector_only_multihop_pct if eval_summary else 0.0,
        eval_summary.hybrid_graphrag_multihop_pct if eval_summary else 0.0,
        eval_summary.avg_faithfulness_pct if eval_summary else qa_answer.faithfulness_pct,
        elapsed_ms,
    )
    return report, store, qa_answer, eval_summary


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="graphrag-neo4j",
        description="Hybrid GraphRAG con Neo4j 5 Vector Index + Knowledge Graph, citas y evaluación multi-salto.",
    )
    parser.add_argument("--validate-graphrag", action="store_true", help="Audita Cypher Vector Index, Schema, Compose y OWASP.")
    parser.add_argument("--ask", type=str, default=None, help="Pregunta multi-salto o de arquitectura a consultar.")
    parser.add_argument("--evaluate", action="store_true", help="Ejecuta el benchmark Vector-Only vs Hybrid GraphRAG.")
    parser.add_argument("--mode", choices=("memory", "neo4j"), default=None)
    parser.add_argument("--top-k", type=int, default=None)
    parser.add_argument("--max-hops", type=int, default=None)
    parser.add_argument("--role", choices=("analyst", "sre", "dpo", "admin"), default="analyst", help="Rol RBAC para control de acceso por clasificación (mínimo privilegio por defecto: analyst).")
    parser.add_argument("--json-summary", action="store_true", help="Imprime salida completa en JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.mode:
            config = dataclasses.replace(config, graphrag_mode=args.mode)

        if args.validate_graphrag:
            val = validate_graphrag_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(val), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos GraphRAG validados (%d controles): %s",
                    len(val.checks_passed),
                    ", ".join(val.checks_passed),
                )
            if not val.passed:
                for err in val.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        run_eval = bool(args.evaluate or not args.ask)
        report, _store, _ans, _eval = run_graphrag_pipeline(
            config,
            query=args.ask,
            top_k=args.top_k,
            max_hops=args.max_hops,
            run_evaluation=run_eval,
            role=args.role,
        )
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI graphrag-neo4j: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
