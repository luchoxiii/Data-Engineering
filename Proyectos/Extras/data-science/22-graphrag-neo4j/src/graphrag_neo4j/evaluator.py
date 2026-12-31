"""Evaluador cuantitativo Vector-Only RAG vs Hybrid GraphRAG (Recall@K, MRR, Multi-Hop, Faithfulness y Abstención)."""

from __future__ import annotations

from dataclasses import dataclass

from .config import GraphRAGConfig
from .embeddings import EmbeddingProvider
from .graphrag_engine import InMemoryGraphRAGStore, RetrievalResult
from .synthesizer import synthesize_grounded_answer


@dataclass(frozen=True)
class EvalCase:
    case_id: str
    query: str
    query_type: str  # "single_hop" | "multi_hop" | "unanswerable"
    expected_entity_id: str | None
    expected_chunk_id: str | None


@dataclass(frozen=True)
class EvalCaseResult:
    case_id: str
    query_type: str
    vector_only_hit: bool
    hybrid_graphrag_hit: bool
    vector_only_rr: float
    hybrid_graphrag_rr: float
    hybrid_faithfulness_pct: float
    hybrid_citations_count: int
    hybrid_status: str
    vector_only_chunk_hit: bool = False
    vector_only_entity_hit: bool = False
    hybrid_graphrag_chunk_hit: bool = False
    hybrid_graphrag_entity_hit: bool = False


@dataclass(frozen=True)
class BenchmarkSummary:
    total_cases: int
    vector_only_recall_pct: float
    hybrid_graphrag_recall_pct: float
    vector_only_multihop_pct: float
    hybrid_graphrag_multihop_pct: float
    vector_only_mrr: float
    hybrid_graphrag_mrr: float
    avg_faithfulness_pct: float
    abstention_accuracy_pct: float
    case_results: list[EvalCaseResult]
    retrieval_top_k: int = 0
    vector_only_chunk_hit_rate: float = 0.0
    vector_only_entity_hit_rate: float = 0.0
    vector_only_multihop_coverage_rate: float = 0.0
    hybrid_graphrag_chunk_hit_rate: float = 0.0
    hybrid_graphrag_entity_hit_rate: float = 0.0
    hybrid_graphrag_multihop_coverage_rate: float = 0.0


DEFAULT_EVAL_BENCHMARK: tuple[EvalCase, ...] = (
    EvalCase(
        case_id="EVAL-01",
        query="¿En qué almacén guarda historial inmutable Payments Stream Service?",
        query_type="single_hop",
        expected_entity_id="DS_DELTA_LEDGER",
        expected_chunk_id="DOC-001#C01",
    ),
    EvalCase(
        case_id="EVAL-02",
        query="¿Qué equipo es dueño de la política que gobierna el almacén donde escribe Payments Stream Service?",
        query_type="multi_hop",
        expected_entity_id="TEAM_FINSEC",
        expected_chunk_id="DOC-003#C01",
    ),
    EvalCase(
        case_id="EVAL-03",
        query="¿Qué equipo mantiene el runbook que mitigó el incidente INC-402 Watermark Lag?",
        query_type="multi_hop",
        expected_entity_id="TEAM_SRE",
        expected_chunk_id="DOC-007#C01",
    ),
    EvalCase(
        case_id="EVAL-04",
        query="¿Qué equipo es responsable del runbook que mitigó el incidente de Customer 360 Lakehouse?",
        query_type="multi_hop",
        expected_entity_id="TEAM_DATA_ENG",
        expected_chunk_id="DOC-009#C01",
    ),
    EvalCase(
        case_id="EVAL-05",
        query="¿Qué equipo audita la política de retención que rige el almacén de Retail Graph Recommender?",
        query_type="multi_hop",
        expected_entity_id="TEAM_PRIVACY",
        expected_chunk_id="DOC-005#C01",
    ),
    EvalCase(
        case_id="EVAL-06",
        query="¿Cuál es la temperatura promedio en Marte según las actas de astronomía lunar?",
        query_type="unanswerable",
        expected_entity_id=None,
        expected_chunk_id=None,
    ),
)


def _reciprocal_rank(chunk_ids: list[str], expected_cid: str | None) -> float:
    if not expected_cid:
        return 1.0
    for idx, cid in enumerate(chunk_ids, start=1):
        if cid == expected_cid:
            return round(1.0 / idx, 4)
    return 0.0


def _extract_evidence(res: RetrievalResult) -> tuple[list[str], set[str]]:
    chunk_ids = [ch.chunk_id for ch in res.chunks]
    entities = {e for ch in res.chunks for e in ch.mentioned_entities}
    for t in res.triples:
        entities.add(t.source_id)
        entities.add(t.target_id)
    return chunk_ids, entities


def _score_answerable_case(
    chunk_ids: list[str],
    entities: set[str],
    case: EvalCase,
) -> tuple[bool, bool, bool]:
    chunk_hit = True if case.expected_chunk_id is None else (case.expected_chunk_id in chunk_ids)
    entity_hit = True if case.expected_entity_id is None else (case.expected_entity_id in entities)
    combined_hit = chunk_hit and entity_hit
    return chunk_hit, entity_hit, combined_hit


def evaluate_vector_vs_hybrid(
    store: InMemoryGraphRAGStore,
    embedder: EmbeddingProvider,
    config: GraphRAGConfig,
    *,
    cases: tuple[EvalCase, ...] = DEFAULT_EVAL_BENCHMARK,
    role: str = "admin",
) -> BenchmarkSummary:
    """Compara Vector-Only RAG contra Hybrid GraphRAG con presupuesto top_k y criterios de evaluación simétricos."""
    results: list[EvalCaseResult] = []
    answerable_cnt = 0
    multihop_cnt = 0
    unanswerable_cnt = 0

    vec_hits = 0
    hyb_hits = 0
    vec_chunk_hits = 0
    hyb_chunk_hits = 0
    vec_entity_hits = 0
    hyb_entity_hits = 0
    vec_mh_hits = 0
    hyb_mh_hits = 0
    vec_rr_sum = 0.0
    hyb_rr_sum = 0.0
    faith_sum = 0.0
    abstention_ok = 0

    eval_top_k = config.top_k_chunks

    for c in cases:
        vec_res = store.vector_only_retrieve(
            c.query,
            embedder,
            top_k=eval_top_k,
            min_similarity=config.min_similarity_threshold,
            role=role,
        )
        hyb_res = store.hybrid_retrieve(
            c.query,
            embedder,
            top_k=eval_top_k,
            max_hops=max(config.max_graph_hops, 3),
            min_similarity=config.min_similarity_threshold,
            role=role,
        )
        ans = synthesize_grounded_answer(hyb_res, config)

        vec_cids, vec_ents = _extract_evidence(vec_res)
        hyb_cids, hyb_ents = _extract_evidence(hyb_res)

        if c.query_type == "unanswerable":
            unanswerable_cnt += 1
            vec_chunk_hit = False
            vec_entity_hit = False
            hyb_chunk_hit = False
            hyb_entity_hit = False
            vec_hit = len(vec_res.chunks) == 0
            hyb_hit = ans.status == "INSUFFICIENT_EVIDENCE"
            if hyb_hit:
                abstention_ok += 1
            v_rr = 1.0 if vec_hit else 0.0
            h_rr = 1.0 if hyb_hit else 0.0
        else:
            answerable_cnt += 1
            vec_chunk_hit, vec_entity_hit, vec_hit = _score_answerable_case(vec_cids, vec_ents, c)
            hyb_chunk_hit, hyb_entity_hit, hyb_hit = _score_answerable_case(hyb_cids, hyb_ents, c)
            v_rr = _reciprocal_rank(vec_cids, c.expected_chunk_id)
            h_rr = _reciprocal_rank(hyb_cids, c.expected_chunk_id)
            vec_rr_sum += v_rr
            hyb_rr_sum += h_rr
            if vec_chunk_hit:
                vec_chunk_hits += 1
            if vec_entity_hit:
                vec_entity_hits += 1
            if hyb_chunk_hit:
                hyb_chunk_hits += 1
            if hyb_entity_hit:
                hyb_entity_hits += 1
            if vec_hit:
                vec_hits += 1
            if hyb_hit:
                hyb_hits += 1
            if c.query_type == "multi_hop":
                multihop_cnt += 1
                if vec_hit:
                    vec_mh_hits += 1
                if hyb_hit:
                    hyb_mh_hits += 1

        faith_sum += ans.faithfulness_pct
        results.append(
            EvalCaseResult(
                case_id=c.case_id,
                query_type=c.query_type,
                vector_only_hit=vec_hit,
                hybrid_graphrag_hit=hyb_hit,
                vector_only_rr=v_rr,
                hybrid_graphrag_rr=h_rr,
                hybrid_faithfulness_pct=ans.faithfulness_pct,
                hybrid_citations_count=len(ans.citations),
                hybrid_status=ans.status,
                vector_only_chunk_hit=vec_chunk_hit,
                vector_only_entity_hit=vec_entity_hit,
                hybrid_graphrag_chunk_hit=hyb_chunk_hit,
                hybrid_graphrag_entity_hit=hyb_entity_hit,
            )
        )

    ans_denom = max(answerable_cnt, 1)
    mh_denom = max(multihop_cnt, 1)
    unans_denom = max(unanswerable_cnt, 1)
    vec_chunk_rate = round(vec_chunk_hits / ans_denom, 4)
    vec_entity_rate = round(vec_entity_hits / ans_denom, 4)
    vec_mh_rate = round(vec_mh_hits / mh_denom, 4)
    hyb_chunk_rate = round(hyb_chunk_hits / ans_denom, 4)
    hyb_entity_rate = round(hyb_entity_hits / ans_denom, 4)
    hyb_mh_rate = round(hyb_mh_hits / mh_denom, 4)
    return BenchmarkSummary(
        total_cases=len(cases),
        vector_only_recall_pct=round((vec_hits / ans_denom) * 100.0, 2),
        hybrid_graphrag_recall_pct=round((hyb_hits / ans_denom) * 100.0, 2),
        vector_only_multihop_pct=round((vec_mh_hits / mh_denom) * 100.0, 2),
        hybrid_graphrag_multihop_pct=round((hyb_mh_hits / mh_denom) * 100.0, 2),
        vector_only_mrr=round(vec_rr_sum / ans_denom, 4),
        hybrid_graphrag_mrr=round(hyb_rr_sum / ans_denom, 4),
        avg_faithfulness_pct=round(faith_sum / max(len(cases), 1), 2),
        abstention_accuracy_pct=round((abstention_ok / unans_denom) * 100.0, 2),
        case_results=results,
        retrieval_top_k=eval_top_k,
        vector_only_chunk_hit_rate=vec_chunk_rate,
        vector_only_entity_hit_rate=vec_entity_rate,
        vector_only_multihop_coverage_rate=vec_mh_rate,
        hybrid_graphrag_chunk_hit_rate=hyb_chunk_rate,
        hybrid_graphrag_entity_hit_rate=hyb_entity_rate,
        hybrid_graphrag_multihop_coverage_rate=hyb_mh_rate,
    )
