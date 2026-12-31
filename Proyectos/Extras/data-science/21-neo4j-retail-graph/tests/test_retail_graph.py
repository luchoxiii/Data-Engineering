"""Pruebas funcionales, algorítmicas (Jaccard, Louvain, PageRank, Top-N), idempotencia y Neo4j 5/GDS."""

from __future__ import annotations

import json
import sqlite3
import sys
import types
from contextlib import closing
from pathlib import Path

import pytest

from retail_graph.config import RetailGraphConfig
from retail_graph.data_generator import generate_retail_order_lines
from retail_graph.graph_engine import InMemoryRetailGraph, validate_and_clean_order_lines
from retail_graph.neo4j_adapter import split_cypher_statements
from retail_graph.pipeline import main, run_retail_graph_pipeline
from retail_graph.validator import validate_graph_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> RetailGraphConfig:
    base = dict(
        graph_mode="memory",
        neo4j_uri="bolt://127.0.0.1:7687",
        neo4j_database="neo4j",
        neo4j_user="neo4j",
        neo4j_password="",
        default_orders_count=400,
        min_jaccard_similarity=0.15,
        top_k_recommendations=5,
        min_copurchase_support=2,
        louvain_resolution=1.0,
        pagerank_damping=0.85,
        export_dir=tmp_path / "exports",
        quarantine_dir=tmp_path / "quarantine",
        audit_db_path=tmp_path / "audit.db",
        max_input_rows=250_000,
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return RetailGraphConfig(**base)  # type: ignore[arg-type]


def test_e2e_retail_graph_jaccard_louvain_pagerank_and_exports(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    report, graph = run_retail_graph_pipeline(cfg, total_orders=600, seed=42, recommend_customer="CUST-0001", top_k=5)

    assert report.raw_rows > 600
    assert report.valid_lines > 0
    assert report.duplicates_skipped > 0
    assert report.quarantined_rows > 0
    assert report.valid_lines + report.duplicates_skipped + report.quarantined_rows == report.raw_rows

    # 4 clusters naturales -> Louvain debe descubrir comunidades con modularidad Q claramente positiva
    assert 2 <= report.communities_count <= 8
    assert report.modularity_q > 0.35

    # PageRank debe sumar ~1.0 sobre todos los productos
    pr_sum = sum(p.pagerank_score for p in graph.products.values())
    assert abs(pr_sum - 1.0) < 0.02
    assert len(report.top_pagerank_products) == 5

    # Recomendaciones híbridas Top-5: exactamente 5 únicas, nunca compradas y score normalizado en (0, 1]
    bought_by_c1 = graph.customer_products["CUST-0001"]
    assert report.recommendations_exported >= report.graph_counts["customers"] * 4
    assert len(report.sample_recommendations) == 5
    seen_rec_pids: set[str] = set()
    for rec in report.sample_recommendations:
        assert rec["product_id"] not in bought_by_c1
        assert rec["product_id"] not in seen_rec_pids
        seen_rec_pids.add(rec["product_id"])
        assert 0.0 < rec["recommendation_score"] <= 1.0
        assert rec["recommendation_reason"] in {
            "collaborative_jaccard",
            "copurchase_cross_sell",
            "pagerank_popular_hub",
        }

    # Todos los artefactos exportados y auditoría SQLite WAL presentes
    for fname in ("recommendations.csv", "product_communities.csv", "copurchase_pairs.csv", "graph_metrics.json"):
        assert (cfg.export_dir / fname).exists()
    assert (cfg.quarantine_dir / "retail_graph_quarantine.csv").exists()

    with closing(sqlite3.connect(cfg.audit_db_path)) as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM graph_pipeline_runs").fetchone()[0]
    assert cnt == 1


def test_idempotent_merge_and_exact_jaccard_math() -> None:
    rows = [
        {
            "order_id": "ORD-0001",
            "customer_id": "CUST-01",
            "customer_email": "u1@retail-graph.example",
            "segment": "vip",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-A",
            "product_name": "Espresso Beans",
            "category": "Coffee",
            "quantity": 1,
            "unit_price_usd": 20.0,
            "currency": "USD",
            "order_ts": "2025-04-01T10:00:00Z",
        },
        {
            "order_id": "ORD-0001",
            "customer_id": "CUST-01",
            "customer_email": "u1@retail-graph.example",
            "segment": "vip",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-B",
            "product_name": "Oat Milk",
            "category": "Dairy",
            "quantity": 2,
            "unit_price_usd": 5.0,
            "currency": "USD",
            "order_ts": "2025-04-01T10:00:00Z",
        },
        {
            "order_id": "ORD-0002",
            "customer_id": "CUST-02",
            "customer_email": "u2@retail-graph.example",
            "segment": "loyal",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-A",
            "product_name": "Espresso Beans",
            "category": "Coffee",
            "quantity": 1,
            "unit_price_usd": 20.0,
            "currency": "USD",
            "order_ts": "2025-04-01T11:00:00Z",
        },
        {
            "order_id": "ORD-0002",
            "customer_id": "CUST-02",
            "customer_email": "u2@retail-graph.example",
            "segment": "loyal",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-B",
            "product_name": "Oat Milk",
            "category": "Dairy",
            "quantity": 1,
            "unit_price_usd": 5.0,
            "currency": "USD",
            "order_ts": "2025-04-01T11:00:00Z",
        },
        {
            "order_id": "ORD-0002",
            "customer_id": "CUST-02",
            "customer_email": "u2@retail-graph.example",
            "segment": "loyal",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-C",
            "product_name": "Croissant",
            "category": "Bakery",
            "quantity": 1,
            "unit_price_usd": 4.0,
            "currency": "USD",
            "order_ts": "2025-04-01T11:00:00Z",
        },
    ]
    etl = validate_and_clean_order_lines(rows)
    g = InMemoryRetailGraph()
    g.merge_order_lines(etl.valid_lines)
    counts_first = g.summary_counts()
    # Re-ingestar exactamente las mismas líneas no debe duplicar ningún nodo ni relación
    g.merge_order_lines(etl.valid_lines)
    assert g.summary_counts() == counts_first

    # CUST-01={A,B}, CUST-02={A,B,C} -> |inter|=2, |union|=3 -> Jaccard exacto = 2/3
    sims = g.compute_customer_jaccard_similarity(min_similarity=0.1)
    assert abs(sims["CUST-01"][0][1] - (2.0 / 3.0)) < 1e-5

    # Recomendación para CUST-01: PRD-C por Jaccard normalizado (=1.0 porque el único peer compró PRD-C)
    recs = g.recommend_for_customer("CUST-01", top_k=5)
    assert len(recs) == 1
    assert recs[0].product_id == "PRD-C"
    assert recs[0].recommendation_score == 1.0
    assert recs[0].supporting_peers == 1
    assert recs[0].recommendation_reason == "collaborative_jaccard"


def test_cold_start_and_loyal_customer_hybrid_recommendations() -> None:
    """Verifica que un cliente cold-start sin pares Jaccard reciba recomendaciones válidas (PageRank/Co-Purchase)."""
    rows = [
        {
            "order_id": "ORD-CS-1",
            "customer_id": "CUST-COLD",
            "customer_email": "cold@retail-graph.example",
            "segment": "new",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-SOLO",
            "product_name": "Unique Niche Item",
            "category": "Niche",
            "quantity": 1,
            "unit_price_usd": 15.0,
            "currency": "USD",
            "order_ts": "2025-04-01T10:00:00Z",
        },
        {
            "order_id": "ORD-CS-2",
            "customer_id": "CUST-HUB1",
            "customer_email": "hub1@retail-graph.example",
            "segment": "vip",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-H1",
            "product_name": "Popular Coffee",
            "category": "Coffee",
            "quantity": 1,
            "unit_price_usd": 20.0,
            "currency": "USD",
            "order_ts": "2025-04-01T11:00:00Z",
        },
        {
            "order_id": "ORD-CS-2",
            "customer_id": "CUST-HUB1",
            "customer_email": "hub1@retail-graph.example",
            "segment": "vip",
            "store_id": "STR-01",
            "channel": "ecommerce",
            "country": "AR",
            "product_id": "PRD-H2",
            "product_name": "Popular Milk",
            "category": "Dairy",
            "quantity": 1,
            "unit_price_usd": 5.0,
            "currency": "USD",
            "order_ts": "2025-04-01T11:00:00Z",
        },
    ]
    etl = validate_and_clean_order_lines(rows)
    g = InMemoryRetailGraph()
    g.merge_order_lines(etl.valid_lines)
    g.build_copurchase_edges(min_support=1)
    g.compute_customer_jaccard_similarity(min_similarity=0.15)
    g.detect_louvain_communities()
    g.compute_weighted_pagerank()

    recs = g.recommend_for_customer("CUST-COLD", top_k=2)
    assert len(recs) == 2
    assert all(r.product_id != "PRD-SOLO" for r in recs)
    assert all(r.recommendation_reason == "pagerank_popular_hub" for r in recs)


def test_neo4j_adapter_parameterized_cypher_gds_and_fallback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    executed_queries: list[tuple[str, dict]] = []
    fail_gds = {"enabled": False}

    class _FakeResult:
        def __init__(self, rows: list[dict]) -> None:
            self._rows = rows

        def consume(self) -> None:
            return None

        def __iter__(self):
            return iter(self._rows)

    class _FakeSession:
        def __enter__(self):
            return self

        def __exit__(self, *_exc):
            return None

        def run(self, query: str, **params):
            executed_queries.append((query, dict(params)))
            if fail_gds["enabled"] and "gds." in query:
                raise RuntimeError("There is no procedure with the name `gds.graph.drop` registered")
            if "gds.louvain.write" in query:
                return _FakeResult([{"communityCount": 4, "modularity": 0.6123}])
            if "'collaborative_jaccard' AS recommendation_reason" in query:
                return _FakeResult(
                    [
                        {
                            "customer_id": params["customer_id"],
                            "product_id": "PRD-103",
                            "product_name": "Artisan Butter Croissant",
                            "category": "Bakery",
                            "recommendation_score": 0.85,
                            "supporting_peers": 6,
                            "community_id": 0,
                            "pagerank_score": 0.042,
                            "recommendation_reason": "collaborative_jaccard",
                        }
                    ]
                )
            if "'copurchase_cross_sell' AS recommendation_reason" in query:
                return _FakeResult(
                    [
                        {
                            "customer_id": params["customer_id"],
                            "product_id": "PRD-401",
                            "product_name": "Malbec Reserva Mendoza",
                            "category": "Wine",
                            "recommendation_score": 0.55,
                            "supporting_peers": 2,
                            "community_id": 3,
                            "pagerank_score": 0.045,
                            "recommendation_reason": "copurchase_cross_sell",
                        }
                    ]
                )
            if "'pagerank_popular_hub' AS recommendation_reason" in query:
                return _FakeResult(
                    [
                        {
                            "customer_id": params["customer_id"],
                            "product_id": "PRD-201",
                            "product_name": "Mechanical Keyboard TKL",
                            "category": "Electronics",
                            "recommendation_score": 0.044,
                            "supporting_peers": 0,
                            "community_id": 1,
                            "pagerank_score": 0.044,
                            "recommendation_reason": "pagerank_popular_hub",
                        }
                    ]
                )
            return _FakeResult([])

    class _FakeDriver:
        def verify_connectivity(self) -> None:
            return None

        def session(self, database: str = "neo4j"):
            assert database == "neo4j"
            return _FakeSession()

        def close(self) -> None:
            return None

    fake_neo4j = types.ModuleType("neo4j")
    fake_neo4j.GraphDatabase = types.SimpleNamespace(driver=lambda *_a, **_kw: _FakeDriver())  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "neo4j", fake_neo4j)

    cfg_neo = _make_cfg(
        tmp_path / "neo_gds",
        graph_mode="neo4j",
        neo4j_user="neo4j",
        neo4j_password="strong_test_password_123",
    )
    rep, _ = run_retail_graph_pipeline(cfg_neo, total_orders=60, seed=7, top_k=3)
    assert rep.graph_mode == "neo4j"
    assert rep.modularity_q == 0.6123
    assert any("CREATE CONSTRAINT" in q for q, _ in executed_queries)
    assert any("UNWIND $rows" in q and "rows" in p for q, p in executed_queries)
    assert any("DELETE old_cp" in q for q, _ in executed_queries)
    assert any("DELETE old_sim" in q for q, _ in executed_queries)
    assert any("gds.graph.project(" in q and "gds.graph.project.cypher" not in q for q, _ in executed_queries)
    assert any("gds.nodeSimilarity.write" in q for q, _ in executed_queries)
    assert any("gds.louvain.write" in q for q, _ in executed_queries)
    assert any("gds.pageRank.write" in q for q, _ in executed_queries)
    # Verifica que GRAPH_MODE=neo4j consulta realmente las 3 etapas híbridas a Neo4j
    assert len(rep.sample_recommendations) == 3
    assert [r["recommendation_reason"] for r in rep.sample_recommendations] == [
        "collaborative_jaccard",
        "copurchase_cross_sell",
        "pagerank_popular_hub",
    ]
    assert rep.recommendations_exported == rep.graph_counts["customers"] * 3

    # También debe soportar fallback Cypher puro si GDS no está instalado en el cluster
    fail_gds["enabled"] = True
    executed_queries.clear()
    rep_fb, _ = run_retail_graph_pipeline(_make_cfg(tmp_path / "neo_fb", graph_mode="neo4j", neo4j_password="strong_test_password_123"), total_orders=50, seed=9)
    assert rep_fb.valid_lines > 0
    assert any("MERGE (c1)-[r:SIMILAR_TO]->(c2)" in q for q, _ in executed_queries)


def test_cypher_splitter_validator_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    stmts = split_cypher_statements("// comentario con ; peligroso\nCREATE CONSTRAINT a;\nMATCH (n) RETURN n;")
    assert stmts == ["CREATE CONSTRAINT a", "MATCH (n) RETURN n"]

    val = validate_graph_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores en validador Neo4j Retail Graph: {val.errors}"

    monkeypatch.setenv("GRAPH_MODE", "memory")
    monkeypatch.setenv("EXPORT_DIR", str(tmp_path / "exports"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "quarantine"))
    monkeypatch.setenv("AUDIT_DB_PATH", str(tmp_path / "audit.db"))

    assert main(["--validate-graph"]) == 0
    capsys.readouterr()

    assert main(["--orders", "200", "--recommend", "CUST-0001", "--top-k", "3", "--json-summary"]) == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.find("{") :])
    assert payload["valid_lines"] > 0
    assert payload["communities_count"] >= 2
    assert len(payload["sample_recommendations"]) <= 3


def test_generator_bounds_and_deterministic_seed() -> None:
    r1, s1 = generate_retail_order_lines(total_orders=100, seed=123)
    r2, s2 = generate_retail_order_lines(total_orders=100, seed=123)
    assert r1 == r2 and s1 == s2
    with pytest.raises(ValueError):
        generate_retail_order_lines(total_orders=5)


def test_none_fields_order_owner_conflict_and_inverted_jaccard_stress() -> None:
    base_row = {
        "order_id": "ORD-9001",
        "customer_id": "CUST-01",
        "customer_email": "u1@retail-graph.example",
        "segment": "vip",
        "store_id": "STR-01",
        "channel": "ecommerce",
        "country": "AR",
        "product_id": "PRD-101",
        "product_name": "Espresso Beans",
        "category": "Coffee",
        "quantity": 1,
        "unit_price_usd": 20.0,
        "currency": "USD",
        "order_ts": "2025-04-01T10:00:00Z",
    }
    rows = [
        base_row,
        # None no debe convertirse en string literal "None"
        {**base_row, "order_id": "ORD-9002", "product_name": None, "category": None},
        # Conflicto de propietario: mismo order_id con distinto customer_id debe ir a cuarentena
        {**base_row, "customer_id": "CUST-02", "product_id": "PRD-102", "product_name": "Oat Milk"},
    ]
    etl = validate_and_clean_order_lines(rows)
    assert len(etl.valid_lines) == 1
    assert len(etl.quarantine) == 2

    # Stress con 300 clientes / 1500 órdenes y paridad exacta del índice invertido Jaccard
    raw, _ = generate_retail_order_lines(total_orders=1500, num_customers=300, seed=42)
    etl_s = validate_and_clean_order_lines(raw)
    g = InMemoryRetailGraph()
    g.merge_order_lines(etl_s.valid_lines)
    g.build_copurchase_edges(min_support=2)
    sim = g.compute_customer_jaccard_similarity(min_similarity=0.15, top_k_neighbors=10)
    assert len(sim) == len(g.customers)
    # Verificar exactitud matemática contra fórmula de conjuntos sobre una muestra
    sample_c = next(c for c, nbs in sim.items() if nbs)
    nb_c, nb_score = sim[sample_c][0]
    p1, p2 = g.customer_products[sample_c], g.customer_products[nb_c]
    expected = round(len(p1 & p2) / len(p1 | p2), 6)
    assert nb_score == expected


def test_inconsistent_order_headers_and_no_global_predelete_in_cypher() -> None:
    base_row = {
        "order_id": "ORD-7701",
        "customer_id": "CUST-01",
        "customer_email": "u1@retail-graph.example",
        "segment": "vip",
        "store_id": "STR-01",
        "channel": "ecommerce",
        "country": "AR",
        "product_id": "PRD-101",
        "product_name": "Espresso Beans",
        "category": "Coffee",
        "quantity": 1,
        "unit_price_usd": 20.0,
        "currency": "USD",
        "order_ts": "2025-04-01T10:00:00Z",
    }
    rows = [
        base_row,
        # Misma orden con distinta tienda -> pedido inconsistente a cuarentena
        {**base_row, "product_id": "PRD-102", "product_name": "Oat Milk", "store_id": "STR-02"},
        # Misma orden con distinta moneda -> pedido inconsistente a cuarentena
        {**base_row, "product_id": "PRD-103", "product_name": "Croissant", "currency": "EUR"},
        # Misma orden con distinta fecha -> pedido inconsistente a cuarentena
        {**base_row, "product_id": "PRD-104", "product_name": "Dripper", "order_ts": "2025-04-05T10:00:00Z"},
        # Misma orden consistente -> válida
        {**base_row, "product_id": "PRD-105", "product_name": "Filters"},
    ]
    etl = validate_and_clean_order_lines(rows)
    assert len(etl.valid_lines) == 2
    assert len(etl.quarantine) == 3
    assert all("pedido inconsistente" in q.error_reason for q in etl.quarantine)

    # En memoria, intentar mezclar en un segundo lote la misma orden con otra tienda debe fallar explícitamente
    g = InMemoryRetailGraph()
    g.merge_order_lines(etl.valid_lines)
    conflicting = validate_and_clean_order_lines([{**base_row, "store_id": "STR-02", "product_id": "PRD-106"}]).valid_lines
    with pytest.raises(ValueError, match="Pedido inconsistente"):
        g.merge_order_lines(conflicting)

    # Los scripts Cypher no deben ejecutar borrado global previo; la poda ocurre DESPUÉS de reconstruir
    c2 = (PROJECT_ROOT / "cypher" / "02_load_retail_graph.cypher").read_text(encoding="utf-8")
    c3 = (PROJECT_ROOT / "cypher" / "03_gds_similarity_louvain.cypher").read_text(encoding="utf-8")
    assert c2.index("MERGE (p1)-[cp:CO_PURCHASED]->(p2)") < c2.index("DELETE old_cp")
    assert "MATCH ()-[old_cp:CO_PURCHASED]->()" not in c2
    assert c3.index("gds.nodeSimilarity.write") < c3.index("DELETE old_sim")
    assert "MATCH ()-[old_sim:SIMILAR_TO]->()" not in c3


def test_currency_allowlist_rejects_usdx_without_silent_truncation() -> None:
    base_row = {
        "order_id": "ORD-CURR-1",
        "customer_id": "CUST-01",
        "customer_email": "curr@retail-graph.example",
        "segment": "vip",
        "store_id": "STR-01",
        "channel": "ecommerce",
        "country": "AR",
        "product_id": "PRD-101",
        "product_name": "Espresso Beans",
        "category": "Coffee",
        "quantity": 1,
        "unit_price_usd": 20.0,
        "currency": "USDX",
        "order_ts": "2025-04-01T10:00:00Z",
    }
    rows = [
        base_row,
        {**base_row, "order_id": "ORD-CURR-2", "currency": "XYZ"},
        {**base_row, "order_id": "ORD-CURR-3", "currency": "   "},
        {**base_row, "order_id": "ORD-CURR-4", "currency": "eur"},
    ]
    etl = validate_and_clean_order_lines(rows)
    assert len(etl.valid_lines) == 1
    assert etl.valid_lines[0].order_id == "ORD-CURR-4"
    assert etl.valid_lines[0].currency == "EUR"
    assert len(etl.quarantine) == 3
    assert all("currency" in q.error_reason for q in etl.quarantine)
    assert all(ln.currency != "USD" for ln in etl.valid_lines)


def test_generator_rejects_zero_or_invalid_num_customers_with_clear_error() -> None:
    with pytest.raises(ValueError, match="num_customers"):
        generate_retail_order_lines(total_orders=20, num_customers=0)
    with pytest.raises(ValueError, match="num_customers"):
        generate_retail_order_lines(total_orders=20, num_customers=-5)
    with pytest.raises(ValueError, match="num_customers"):
        generate_retail_order_lines(total_orders=20, num_customers=False)  # type: ignore[arg-type]


def test_summary_counts_asymmetric_and_symmetric_similarity_pairs_accurately() -> None:
    g = InMemoryRetailGraph()
    # Asymmetric A -> B (without B -> A) plus symmetric C <-> D => 2 unique undirected pairs (not 3 // 2 == 1)
    g.customer_similarity = {
        "CUST-A": [("CUST-B", 0.75)],
        "CUST-B": [],
        "CUST-C": [("CUST-D", 0.85)],
        "CUST-D": [("CUST-C", 0.85)],
    }
    assert g.summary_counts()["similarity_edges"] == 2
