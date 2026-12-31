"""Adaptador productivo Neo4j 5.x (Bolt + Cypher parametrizado + Neo4j GDS 2.x) sin fallback silencioso."""

from __future__ import annotations

from dataclasses import asdict
from importlib import resources as importlib_resources
from pathlib import Path
from typing import Any
import uuid

from .config import RetailGraphConfig
from .graph_engine import CleanOrderLine, RecommendationItem
from .logger import get_logger
from .security import validate_cypher_identifier

logger = get_logger(__name__)

NEO4J_BATCH_SIZE = 500


def split_cypher_statements(raw_cypher: str) -> list[str]:
    """Divide sentencias Cypher ignorando comentarios de línea `//`."""
    cleaned_lines = [ln for ln in raw_cypher.splitlines() if not ln.lstrip().startswith("//")]
    cleaned = "\n".join(cleaned_lines)
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


class Neo4jGraphAdapter:
    """Ejecuta constraints, ingesta UNWIND MERGE, GDS 2.x y recomendaciones híbridas en Neo4j 5 real."""

    def __init__(self, config: RetailGraphConfig) -> None:
        try:
            from neo4j import GraphDatabase
        except ImportError as exc:
            raise RuntimeError(
                "GRAPH_MODE='neo4j' requiere instalar `pip install -e .[neo4j]` y levantar Neo4j 5 "
                "(ver compose.yaml y scripts/deploy_graph.ps1). Sin fallback silencioso a memoria."
            ) from exc

        if not config.neo4j_user or not config.neo4j_password:
            raise RuntimeError(
                "GRAPH_MODE='neo4j' requiere NEO4J_USER y NEO4J_PASSWORD definidos en variables de entorno."
            )

        validate_cypher_identifier(config.neo4j_database.replace("-", "_").replace(".", "_"), "database")
        self._config = config
        driver_kwargs: dict[str, Any] = {
            "auth": (config.neo4j_user, config.neo4j_password),
            "connection_timeout": 10.0,
            "max_connection_lifetime": 300.0,
            "liveness_check_timeout": 60.0,
        }
        try:
            self._driver = GraphDatabase.driver(config.neo4j_uri, **driver_kwargs)
        except TypeError:
            # Compatibilidad con mocks/drivers simplificados que solo aceptan auth/connection_timeout
            self._driver = GraphDatabase.driver(
                config.neo4j_uri,
                auth=(config.neo4j_user, config.neo4j_password),
                connection_timeout=10.0,
            )
        try:
            self._driver.verify_connectivity()
        except Exception as exc:
            self.close()
            raise RuntimeError(f"No se pudo conectar a Neo4j en '{config.neo4j_uri}': {exc}") from exc

    def close(self) -> None:
        self._driver.close()

    def _read_cypher(self, filename: str) -> str:
        clean_name = Path(filename).name
        candidates = (
            self._config.project_root / "cypher" / clean_name,
            Path.cwd() / "cypher" / clean_name,
        )
        for path in candidates:
            if path.exists():
                return path.read_text(encoding="utf-8")
        return importlib_resources.files("retail_graph.resources").joinpath(clean_name).read_text(encoding="utf-8")

    def _run_cypher_file(self, rel_path: str, params: dict[str, Any] | None = None) -> list[list[dict[str, Any]]]:
        stmts = split_cypher_statements(self._read_cypher(rel_path))
        results: list[list[dict[str, Any]]] = []
        with self._driver.session(database=self._config.neo4j_database) as session:
            for stmt in stmts:
                res = session.run(stmt, **(params or {}))
                results.append([dict(r) for r in res])
        return results

    def apply_constraints(self) -> int:
        outputs = self._run_cypher_file("01_constraints_and_indexes.cypher")
        return len(outputs)

    def load_order_lines(self, lines: list[CleanOrderLine]) -> None:
        """Carga en lotes <=500 filas con UNWIND $rows AS row MERGE y reconstruye CO_PURCHASED en dos fases con $run_token."""
        stmts = split_cypher_statements(self._read_cypher("02_load_retail_graph.cypher"))
        load_stmt = stmts[0]
        post_stmts = stmts[1:]
        run_token = str(uuid.uuid4())

        dict_rows = [asdict(ln) for ln in lines]

        def _exec_all(runner: Any) -> None:
            for idx in range(0, len(dict_rows), NEO4J_BATCH_SIZE):
                batch = dict_rows[idx : idx + NEO4J_BATCH_SIZE]
                runner.run(load_stmt, rows=batch).consume()
            for stmt in post_stmts:
                stmt_params: dict[str, Any] = {}
                if "$min_support" in stmt:
                    stmt_params["min_support"] = self._config.min_copurchase_support
                if "$run_token" in stmt:
                    stmt_params["run_token"] = run_token
                runner.run(stmt, **stmt_params).consume()

        with self._driver.session(database=self._config.neo4j_database) as session:
            if hasattr(session, "execute_write"):
                session.execute_write(_exec_all)
            elif hasattr(session, "begin_transaction"):
                with session.begin_transaction() as tx:
                    _exec_all(tx)
                    tx.commit()
            else:
                _exec_all(session)

    def run_gds_algorithms(self) -> dict[str, Any]:
        """Ejecuta Jaccard, Louvain y PageRank en Neo4j GDS 2.x (con fallback Cypher puro si GDS no está cargado)."""
        params = {
            "min_similarity": self._config.min_jaccard_similarity,
            "damping_factor": self._config.pagerank_damping,
        }
        try:
            outputs = self._run_cypher_file("cypher/03_gds_similarity_louvain.cypher", params=params)
            louvain_row: dict[str, Any] = {}
            for rows in outputs:
                if rows and "modularity" in rows[0]:
                    louvain_row = rows[0]
                    break
            return {
                "engine": "neo4j_gds",
                "community_count": int(louvain_row.get("communityCount", 0)),
                "modularity": float(louvain_row.get("modularity", 0.0)),
            }
        except Exception as exc:
            err_l = str(exc).lower()
            if not any(tok in err_l for tok in ("gds.", "procedure", "co_purchased")):
                raise
            logger.warning("Neo4j GDS no aplicable (%s); ejecutando fallback Cypher puro para similitud Jaccard.", exc)
            run_token = str(uuid.uuid4())
            fallback_jaccard = """
            MATCH (c1:Customer)-[:PLACED]->(:Order)-[:CONTAINS]->(p:Product)<-[:CONTAINS]-(:Order)<-[:PLACED]-(c2:Customer)
            WHERE c1.customer_id < c2.customer_id
            WITH c1, c2, count(DISTINCT p) AS inter
            MATCH (c1)-[:PLACED]->(:Order)-[:CONTAINS]->(p1:Product)
            WITH c1, c2, inter, count(DISTINCT p1) AS deg1
            MATCH (c2)-[:PLACED]->(:Order)-[:CONTAINS]->(p2:Product)
            WITH c1, c2, inter, deg1, count(DISTINCT p2) AS deg2
            WITH c1, c2, toFloat(inter) / (deg1 + deg2 - inter) AS jacc
            WHERE jacc >= $min_similarity
            MERGE (c1)-[r:SIMILAR_TO]->(c2) SET r.jaccard_score = round(jacc, 6), r.run_token = $run_token
            MERGE (c2)-[r2:SIMILAR_TO]->(c1) SET r2.jaccard_score = round(jacc, 6), r2.run_token = $run_token
            """
            prune_stale_sim = """
            MATCH (:Customer)-[old_sim:SIMILAR_TO]->(:Customer)
            WHERE old_sim.run_token IS NULL OR old_sim.run_token <> $run_token
            DELETE old_sim
            """

            def _exec_fallback(runner: Any) -> None:
                runner.run(
                    fallback_jaccard,
                    min_similarity=self._config.min_jaccard_similarity,
                    run_token=run_token,
                ).consume()
                runner.run(prune_stale_sim, run_token=run_token).consume()

            with self._driver.session(database=self._config.neo4j_database) as session:
                if hasattr(session, "execute_write"):
                    session.execute_write(_exec_fallback)
                else:
                    _exec_fallback(session)
            return {"engine": "neo4j_cypher_fallback", "community_count": 0, "modularity": 0.0}

    @staticmethod
    def _record_to_item(r: dict[str, Any], default_reason: str) -> RecommendationItem:
        return RecommendationItem(
            customer_id=str(r["customer_id"]),
            product_id=str(r["product_id"]),
            product_name=str(r["product_name"]),
            category=str(r.get("category", "unknown")),
            recommendation_score=round(float(r.get("recommendation_score", 0.0)), 4),
            supporting_peers=int(r.get("supporting_peers", 0)),
            community_id=int(r["community_id"]) if r.get("community_id") is not None else -1,
            pagerank_score=round(float(r.get("pagerank_score", 0.0)), 4),
            recommendation_reason=str(r.get("recommendation_reason", default_reason)),
        )

    def recommend_for_customer(self, customer_id: str, *, top_k: int = 5) -> list[RecommendationItem]:
        """Ejecuta las 3 etapas híbridas directamente en Neo4j 5 (Jaccard -> CO_PURCHASED -> PageRank hub)."""
        if top_k <= 0:
            return []
        stmts = split_cypher_statements(self._read_cypher("04_recommendations_and_bi.cypher"))
        collab_stmt, copurchase_stmt, pagerank_stmt = stmts[0], stmts[1], stmts[2]

        recs: list[RecommendationItem] = []
        seen_pids: list[str] = []
        with self._driver.session(database=self._config.neo4j_database) as session:
            # Etapa 1: Colaborativa Jaccard
            for rec in session.run(collab_stmt, customer_id=customer_id, top_k=top_k):
                item = self._record_to_item(dict(rec), "collaborative_jaccard")
                if item.product_id not in seen_pids:
                    recs.append(item)
                    seen_pids.append(item.product_id)

            # Etapa 2: Cross-Sell CO_PURCHASED
            if len(recs) < top_k:
                rem = top_k - len(recs)
                for rec in session.run(
                    copurchase_stmt,
                    customer_id=customer_id,
                    exclude_product_ids=seen_pids,
                    remaining_k=rem,
                ):
                    item = self._record_to_item(dict(rec), "copurchase_cross_sell")
                    if item.product_id not in seen_pids:
                        recs.append(item)
                        seen_pids.append(item.product_id)

            # Etapa 3: Fallback PageRank Hub
            if len(recs) < top_k:
                rem = top_k - len(recs)
                for rec in session.run(
                    pagerank_stmt,
                    customer_id=customer_id,
                    exclude_product_ids=seen_pids,
                    remaining_k=rem,
                ):
                    item = self._record_to_item(dict(rec), "pagerank_popular_hub")
                    if item.product_id not in seen_pids:
                        recs.append(item)
                        seen_pids.append(item.product_id)

        return recs[:top_k]

    def recommend_all_customers(self, customer_ids: list[str], *, top_k: int = 5) -> list[RecommendationItem]:
        all_items: list[RecommendationItem] = []
        for cid in customer_ids:
            all_items.extend(self.recommend_for_customer(cid, top_k=top_k))
        return all_items
