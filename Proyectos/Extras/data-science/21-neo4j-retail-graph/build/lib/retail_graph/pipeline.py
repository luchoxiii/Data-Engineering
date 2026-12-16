"""Orquestador y CLI `retail-graph` (ETL idempotente, Neo4j 5/GDS, Jaccard, Louvain, PageRank y Top-N)."""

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

from .config import RetailGraphConfig, load_config
from .data_generator import DatasetStats, generate_retail_order_lines
from .graph_engine import (
    SAFE_CUST_ID_RE,
    CoPurchaseEdge,
    InMemoryRetailGraph,
    QuarantineRecord,
    RecommendationItem,
    validate_and_clean_order_lines,
)
from .logger import get_logger
from .neo4j_adapter import Neo4jGraphAdapter
from .security import rust_acceleration_status, safe_subpath, sanitize_csv_values_batch
from .validator import validate_graph_artifacts

logger = get_logger(__name__)

AUDIT_SCHEMA = """
CREATE TABLE IF NOT EXISTS graph_pipeline_runs (
    run_id TEXT PRIMARY KEY,
    started_utc TEXT NOT NULL,
    graph_mode TEXT NOT NULL,
    raw_rows INTEGER NOT NULL,
    valid_lines INTEGER NOT NULL,
    duplicates_skipped INTEGER NOT NULL,
    quarantined_rows INTEGER NOT NULL,
    customers_count INTEGER NOT NULL,
    orders_count INTEGER NOT NULL,
    products_count INTEGER NOT NULL,
    copurchase_edges INTEGER NOT NULL,
    similarity_edges INTEGER NOT NULL,
    communities_count INTEGER NOT NULL,
    modularity_q REAL NOT NULL,
    recommendations_exported INTEGER NOT NULL,
    elapsed_ms REAL NOT NULL
);

CREATE TRIGGER IF NOT EXISTS trg_graph_pipeline_runs_immutable_update
BEFORE UPDATE ON graph_pipeline_runs
BEGIN
    SELECT RAISE(ABORT, 'Bitácora de auditoría graph_pipeline_runs es inmutable (UPDATE prohibido)');
END;

CREATE TRIGGER IF NOT EXISTS trg_graph_pipeline_runs_immutable_delete
BEFORE DELETE ON graph_pipeline_runs
BEGIN
    SELECT RAISE(ABORT, 'Bitácora de auditoría graph_pipeline_runs es inmutable (DELETE prohibido)');
END;
"""


@dataclass(frozen=True)
class GraphPipelineReport:
    run_id: str
    graph_mode: str
    raw_rows: int
    valid_lines: int
    duplicates_skipped: int
    quarantined_rows: int
    graph_counts: dict[str, int]
    communities_count: int
    modularity_q: float
    top_pagerank_products: list[dict[str, Any]]
    recommendations_exported: int
    sample_recommendations: list[dict[str, Any]]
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
    safe_cols = {
        col: sanitize_csv_values_batch([str(r.get(col, "")) for r in rows]) for col in fieldnames
    }
    with out_path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        writer.writerow(fieldnames)
        if rows:
            writer.writerows(zip(*(safe_cols[col] for col in fieldnames)))
    return out_path


def _export_quarantine(records: list[QuarantineRecord], quarantine_dir: Path) -> Path | None:
    quarantine_dir.mkdir(parents=True, exist_ok=True)
    out_path = safe_subpath(quarantine_dir, "retail_graph_quarantine.csv")
    if not records:
        if out_path.exists():
            out_path.unlink()
        return None
    seen: set[tuple[str, str, str]] = set()
    rows: list[dict[str, Any]] = []
    for r in records:
        sig = (r.order_id, r.error_reason, r.redacted_payload)
        if sig not in seen:
            seen.add(sig)
            rows.append(dataclasses.asdict(r))
    return _write_sanitized_csv(out_path, ["order_id", "error_reason", "redacted_payload"], rows)


def run_retail_graph_pipeline(
    config: RetailGraphConfig,
    *,
    total_orders: int | None = None,
    seed: int = 42,
    raw_rows: list[dict[str, Any]] | None = None,
    recommend_customer: str | None = None,
    top_k: int | None = None,
) -> tuple[GraphPipelineReport, InMemoryRetailGraph]:
    """Ejecuta el pipeline completo: ETL + cuarentena -> Grafo (memoria/Neo4j) -> Jaccard/Louvain/PageRank -> Top-N."""
    t0 = time.perf_counter()
    run_id = str(uuid.uuid4())
    started_utc = datetime.now(timezone.utc).isoformat()
    k = top_k if top_k is not None else config.top_k_recommendations
    if not (1 <= k <= 50):
        raise ValueError(f"top_k fuera de rango [1, 50]: {k}")

    if raw_rows is None:
        orders_n = total_orders if total_orders is not None else config.default_orders_count
        raw_rows, _stats = generate_retail_order_lines(total_orders=orders_n, seed=seed)

    etl = validate_and_clean_order_lines(raw_rows, max_input_rows=config.max_input_rows)
    _export_quarantine(etl.quarantine, config.quarantine_dir)

    # Motor en memoria (siempre construido para métricas, comunidades, CSVs y verificación local)
    graph = InMemoryRetailGraph()
    graph.merge_order_lines(etl.valid_lines)
    copurchase: list[CoPurchaseEdge] = graph.build_copurchase_edges(min_support=config.min_copurchase_support)
    graph.compute_customer_jaccard_similarity(
        min_similarity=config.min_jaccard_similarity,
        top_k_neighbors=10,
    )
    comm_map, modularity_q = graph.detect_louvain_communities(resolution=config.louvain_resolution)
    pr_scores = graph.compute_weighted_pagerank(damping=config.pagerank_damping)

    if recommend_customer is not None and not SAFE_CUST_ID_RE.match(recommend_customer.strip()):
        raise ValueError(f"recommend_customer inválido (CWE-943): '{recommend_customer}'")
    target_cid = recommend_customer.strip() if recommend_customer else (sorted(graph.customers.keys())[0] if graph.customers else "")
    all_recs: list[RecommendationItem] = []
    sample_recs_items: list[RecommendationItem] = []

    if config.graph_mode == "neo4j":
        neo4j_adapter = Neo4jGraphAdapter(config)
        try:
            neo4j_adapter.apply_constraints()
            neo4j_adapter.load_order_lines(etl.valid_lines)
            gds_info = neo4j_adapter.run_gds_algorithms()
            if gds_info.get("engine") == "neo4j_gds" and gds_info.get("modularity"):
                modularity_q = round(float(gds_info["modularity"]), 4)
            # Consultar recomendaciones reales directamente desde Neo4j 5 antes de cerrar el driver
            all_recs = neo4j_adapter.recommend_all_customers(sorted(graph.customers.keys()), top_k=k)
            if target_cid:
                sample_recs_items = neo4j_adapter.recommend_for_customer(target_cid, top_k=k)
        finally:
            neo4j_adapter.close()
    else:
        for cid in sorted(graph.customers.keys()):
            all_recs.extend(graph.recommend_for_customer(cid, top_k=k))
        if target_cid:
            sample_recs_items = graph.recommend_for_customer(target_cid, top_k=k)

    sample_recs = [dataclasses.asdict(r) for r in sample_recs_items]

    # Exportar artefactos analíticos sanitizados (CWE-1236 + CWE-22)
    config.export_dir.mkdir(parents=True, exist_ok=True)
    _write_sanitized_csv(
        safe_subpath(config.export_dir, "recommendations.csv"),
        [
            "customer_id",
            "product_id",
            "product_name",
            "category",
            "recommendation_score",
            "supporting_peers",
            "community_id",
            "pagerank_score",
            "recommendation_reason",
        ],
        [dataclasses.asdict(r) for r in all_recs],
    )
    community_rows = [
        {
            "product_id": p.product_id,
            "product_name": p.product_name,
            "category": p.category,
            "unit_price_usd": p.unit_price_usd,
            "louvain_community": p.louvain_community,
            "pagerank_score": round(p.pagerank_score, 6),
        }
        for p in sorted(graph.products.values(), key=lambda x: (x.louvain_community, -x.pagerank_score, x.product_id))
    ]
    _write_sanitized_csv(
        safe_subpath(config.export_dir, "product_communities.csv"),
        ["product_id", "product_name", "category", "unit_price_usd", "louvain_community", "pagerank_score"],
        community_rows,
    )
    _write_sanitized_csv(
        safe_subpath(config.export_dir, "copurchase_pairs.csv"),
        ["product_a", "product_b", "weight", "support_pct", "confidence_a_to_b", "lift"],
        [dataclasses.asdict(e) for e in copurchase],
    )

    counts = graph.summary_counts()
    communities_count = len(set(comm_map.values())) if comm_map else 0
    top_pr = [
        {
            "product_id": pid,
            "product_name": graph.products[pid].product_name,
            "category": graph.products[pid].category,
            "community_id": graph.products[pid].louvain_community,
            "pagerank_score": round(sc, 4),
        }
        for pid, sc in sorted(pr_scores.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
    ]
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    report = GraphPipelineReport(
        run_id=run_id,
        graph_mode=config.graph_mode,
        raw_rows=len(raw_rows),
        valid_lines=len(etl.valid_lines),
        duplicates_skipped=etl.duplicates_skipped,
        quarantined_rows=len(etl.quarantine),
        graph_counts=counts,
        communities_count=communities_count,
        modularity_q=modularity_q,
        top_pagerank_products=top_pr,
        recommendations_exported=len(all_recs),
        sample_recommendations=sample_recs,
        elapsed_ms=elapsed_ms,
    )

    safe_subpath(config.export_dir, "graph_metrics.json").write_text(
        json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    with closing(_open_audit_db(config.audit_db_path)) as conn:
        conn.executescript(AUDIT_SCHEMA)
        conn.execute(
            """
            INSERT INTO graph_pipeline_runs (
                run_id, started_utc, graph_mode, raw_rows, valid_lines, duplicates_skipped,
                quarantined_rows, customers_count, orders_count, products_count,
                copurchase_edges, similarity_edges, communities_count, modularity_q,
                recommendations_exported, elapsed_ms
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                started_utc,
                config.graph_mode,
                report.raw_rows,
                report.valid_lines,
                report.duplicates_skipped,
                report.quarantined_rows,
                counts["customers"],
                counts["orders"],
                counts["products"],
                counts["copurchase_edges"],
                counts["similarity_edges"],
                communities_count,
                modularity_q,
                report.recommendations_exported,
                elapsed_ms,
            ),
        )
        conn.commit()
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")

    logger.info(
        "Neo4j Retail Graph OK | modo=%s | filas=%d (válidas=%d, dup=%d, cuarentena=%d) | "
        "nodos(C=%d,O=%d,P=%d) | comunidades=%d (Q=%.4f) | recs=%d | %.1fms",
        config.graph_mode,
        report.raw_rows,
        report.valid_lines,
        report.duplicates_skipped,
        report.quarantined_rows,
        counts["customers"],
        counts["orders"],
        counts["products"],
        communities_count,
        modularity_q,
        report.recommendations_exported,
        elapsed_ms,
    )
    return report, graph


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="retail-graph",
        description="Neo4j 5 + GDS Retail Graph Analytics: Jaccard Similarity, Louvain, PageRank y Top-N.",
    )
    parser.add_argument("--validate-graph", action="store_true", help="Audita Cypher, GDS, Compose Neo4j 5 y OWASP.")
    parser.add_argument("--orders", type=int, default=None, help="Cantidad de órdenes sintéticas (20 a 250000).")
    parser.add_argument("--recommend", type=str, default=None, help="Customer ID objetivo (ej. CUST-0001).")
    parser.add_argument("--top-k", type=int, default=None, help="Cantidad de recomendaciones Top-N (1 a 50).")
    parser.add_argument("--mode", choices=("memory", "neo4j"), default=None, help="Modo de ejecución del grafo.")
    parser.add_argument("--json-summary", action="store_true", help="Imprime métricas y recomendaciones en JSON.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    try:
        config = load_config()
        if args.mode:
            config = dataclasses.replace(config, graph_mode=args.mode)

        if args.validate_graph:
            val = validate_graph_artifacts(config.project_root)
            if args.json_summary:
                print(json.dumps(dataclasses.asdict(val), indent=2, ensure_ascii=False))
            else:
                logger.info(
                    "Artefactos Neo4j Retail Graph validados (%d controles): %s",
                    len(val.checks_passed),
                    ", ".join(val.checks_passed),
                )
            if not val.passed:
                for err in val.errors:
                    logger.error("Validación fallida: %s", err)
                return 1
            return 0

        report, _graph = run_retail_graph_pipeline(
            config,
            total_orders=args.orders,
            recommend_customer=args.recommend,
            top_k=args.top_k,
        )
        if args.json_summary:
            print(json.dumps(dataclasses.asdict(report), indent=2, ensure_ascii=False))
        return 0
    except Exception as exc:  # noqa: BLE001
        logger.error("Fallo en CLI retail-graph: %s: %s", type(exc).__name__, exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
