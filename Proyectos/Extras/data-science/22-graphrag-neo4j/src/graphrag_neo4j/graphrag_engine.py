"""Motor Hybrid GraphRAG en memoria (paridad Neo4j 5 Vector Index + Knowledge Graph Multi-Salto + RRF)."""

from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, field
import re
import unicodedata

from .embeddings import EmbeddingProvider, cosine_similarity
from .extractor import DocumentChunk, ExtractedEntity, ExtractedRelation, ExtractionBatch, match_entities_in_text
from .security import detect_prompt_or_cypher_injection


@dataclass(frozen=True)
class RetrievedChunk:
    chunk_id: str
    doc_id: str
    doc_title: str
    text: str
    score: float
    retrieval_source: str  # "vector" | "graph_expansion" | "hybrid_rrf"
    mentioned_entities: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class RetrievedTriple:
    source_id: str
    source_name: str
    source_type: str
    relation_type: str
    target_id: str
    target_name: str
    target_type: str
    confidence: float
    source_chunk_id: str
    hop_distance: int


@dataclass(frozen=True)
class RetrievalResult:
    query: str
    strategy: str
    chunks: list[RetrievedChunk]
    triples: list[RetrievedTriple]
    seed_entities: list[str]


ROLE_ALLOWED_CLASSIFICATIONS: dict[str, frozenset[str]] = {
    "analyst": frozenset({"public", "internal"}),
    "sre": frozenset({"public", "internal", "confidential"}),
    "dpo": frozenset({"public", "internal", "confidential"}),
    "admin": frozenset({"public", "internal", "confidential"}),
}


def allowed_classifications_for_role(role: str) -> frozenset[str]:
    """Política RBAC Deny-by-Default: un rol desconocido falla explícitamente."""
    norm = role.strip().lower()
    if norm not in ROLE_ALLOWED_CLASSIFICATIONS:
        raise ValueError(f"Rol RBAC inválido o no autorizado (Deny-by-Default): '{role}'")
    return ROLE_ALLOWED_CLASSIFICATIONS[norm]


RELATION_SEMANTIC_HINTS: dict[str, str] = {
    "STORES_IN": "almacen almacena escribe persiste ledger store warehouse",
    "GOVERNED_BY": "politica gobierna regido cumplimiento policy compliance retencion",
    "OWNED_BY": "dueno equipo responsable propiedad audita mantiene team owner",
    "MITIGATED_BY": "incidente mitigo resuelto runbook playbook",
    "AFFECTED": "incidente afecto postmortem falla",
    "RUNS_ON": "ejecuta cluster motor runtime",
    "DEPENDS_ON": "depende orquestacion scheduler",
}


def _normalized_tokens(text: str) -> set[str]:
    decomposed = unicodedata.normalize("NFKD", text.lower())
    ascii_text = "".join(ch for ch in decomposed if not unicodedata.combining(ch))
    return set(re.findall(r"[a-z0-9_]+", ascii_text))


def rank_triples_for_query(
    triples: list[RetrievedTriple],
    query: str,
    embedder: EmbeddingProvider,
    chunk_embeddings: dict[str, list[float]] | None = None,
) -> list[RetrievedTriple]:
    """Ordena triples recuperados combinando relevancia semántica bilingüe y distancia en saltos."""
    q_vec = embedder.embed(query)
    emb_map = chunk_embeddings or {}
    triple_sim_cache: dict[tuple[str, str, str], float] = {}

    def _key(t: RetrievedTriple) -> tuple[float, int, str]:
        sig = (t.source_id, t.relation_type, t.target_id)
        t_sim = triple_sim_cache.get(sig)
        if t_sim is None:
            sem_hint = RELATION_SEMANTIC_HINTS.get(t.relation_type, "")
            triple_vec = embedder.embed(f"{t.source_name} {t.relation_type} {t.target_name} {sem_hint}")
            t_sim = max(0.0, cosine_similarity(q_vec, triple_vec))
            triple_sim_cache[sig] = t_sim
        c_sim = max(0.0, cosine_similarity(q_vec, emb_map.get(t.source_chunk_id, [])))
        relevance = (t_sim * 2.0 + c_sim) + (0.12 / float(max(t.hop_distance, 1)))
        return (-round(relevance, 5), t.hop_distance, t.source_chunk_id)

    return sorted(triples, key=_key)


class InMemoryGraphRAGStore:
    """Almacén híbrido determinístico (Índice Vectorial Cosine + Knowledge Graph Multi-Salto)."""

    def __init__(self) -> None:
        self.chunks: dict[str, DocumentChunk] = {}
        self.embeddings: dict[str, list[float]] = {}
        self.entities: dict[str, ExtractedEntity] = {}
        self.chunk_to_entities: dict[str, set[str]] = defaultdict(set)
        self.entity_to_chunks: dict[str, set[str]] = defaultdict(set)
        self.relations: dict[tuple[str, str, str, str], ExtractedRelation] = {}
        self.adj: dict[str, list[ExtractedRelation]] = defaultdict(list)

    def ingest(
        self,
        batch: ExtractionBatch,
        embedder: EmbeddingProvider,
        *,
        precomputed_embeddings: dict[str, list[float]] | None = None,
    ) -> None:
        """Ingesta idempotente con limpieza de chunks/triples obsoletos por doc_id (paridad Neo4j)."""
        incoming_doc_ids = {ch.doc_id for ch in batch.chunks}
        if incoming_doc_ids:
            stale_cids = [cid for cid, ch in self.chunks.items() if ch.doc_id in incoming_doc_ids]
            for cid in stale_cids:
                self.chunks.pop(cid, None)
                self.embeddings.pop(cid, None)
                for eid in self.chunk_to_entities.pop(cid, set()):
                    self.entity_to_chunks[eid].discard(cid)
            stale_rkeys = [
                k for k in self.relations if any(k[3].startswith(f"{did}#") for did in incoming_doc_ids)
            ]
            if stale_rkeys:
                for k in stale_rkeys:
                    self.relations.pop(k, None)
                self.adj = defaultdict(list)
                for rel in self.relations.values():
                    self.adj[rel.source_id].append(rel)
                    self.adj[rel.target_id].append(rel)

        for chunk in batch.chunks:
            self.chunks[chunk.chunk_id] = chunk
            if precomputed_embeddings and chunk.chunk_id in precomputed_embeddings:
                self.embeddings[chunk.chunk_id] = precomputed_embeddings[chunk.chunk_id]
            else:
                embed_input = f"{chunk.doc_title}. {chunk.text}" if chunk.chunk_index == 1 else chunk.text
                self.embeddings[chunk.chunk_id] = embedder.embed(embed_input)

        for cid, ents in batch.chunk_entities.items():
            for ent in ents:
                self.entities[ent.entity_id] = ent
                self.chunk_to_entities[cid].add(ent.entity_id)
                self.entity_to_chunks[ent.entity_id].add(cid)

        for rel in batch.relations:
            key = (rel.source_id, rel.relation_type, rel.target_id, rel.source_chunk_id)
            if key not in self.relations:
                self.relations[key] = rel
                self.adj[rel.source_id].append(rel)
                self.adj[rel.target_id].append(rel)

        # Poda de entidades huérfanas tras re-ingesta (paridad exacta con Cypher orphan_entities_removed)
        if incoming_doc_ids:
            orphan_eids = [
                eid
                for eid in list(self.entities)
                if not self.entity_to_chunks.get(eid) and not self.adj.get(eid)
            ]
            for eid in orphan_eids:
                self.entities.pop(eid, None)
                self.entity_to_chunks.pop(eid, None)
                self.adj.pop(eid, None)

    def summary_counts(self) -> dict[str, int]:
        docs = {c.doc_id for c in self.chunks.values()}
        mentions = sum(len(v) for v in self.chunk_to_entities.values())
        return {
            "documents": len(docs),
            "chunks": len(self.chunks),
            "entities": len(self.entities),
            "mentions": mentions,
            "relations": len(self.relations),
        }

    def vector_only_retrieve(
        self,
        query: str,
        embedder: EmbeddingProvider,
        *,
        top_k: int = 3,
        min_similarity: float = 0.18,
        role: str = "analyst",
    ) -> RetrievalResult:
        """Baseline Vector-Only RAG con filtrado RBAC por clasificación (OWASP LLM06)."""
        inj = detect_prompt_or_cypher_injection(query)
        if inj:
            raise ValueError(f"Consulta bloqueada por política OWASP LLM01 / CWE-943 ({inj}).")

        allowed = allowed_classifications_for_role(role)
        q_vec = embedder.embed(query)
        scored: list[tuple[float, DocumentChunk]] = []
        for cid, chunk in self.chunks.items():
            if chunk.classification not in allowed:
                continue
            sim = cosine_similarity(q_vec, self.embeddings[cid])
            if sim >= min_similarity:
                scored.append((sim, chunk))
        scored.sort(key=lambda x: (-x[0], x[1].chunk_id))

        top_chunks = [
            RetrievedChunk(
                chunk_id=ch.chunk_id,
                doc_id=ch.doc_id,
                doc_title=ch.doc_title,
                text=ch.text,
                score=round(sim, 4),
                retrieval_source="vector",
                mentioned_entities=sorted(self.chunk_to_entities.get(ch.chunk_id, set())),
            )
            for sim, ch in scored[:top_k]
        ]
        return RetrievalResult(
            query=query,
            strategy="vector_only",
            chunks=top_chunks,
            triples=[],
            seed_entities=[],
        )

    def hybrid_retrieve(
        self,
        query: str,
        embedder: EmbeddingProvider,
        *,
        top_k: int = 4,
        max_hops: int = 3,
        min_similarity: float = 0.18,
        role: str = "analyst",
    ) -> RetrievalResult:
        """Hybrid GraphRAG: Vector Search + Seed Entities + BFS Multi-Salto filtrado por RBAC + RRF."""
        allowed = allowed_classifications_for_role(role)
        vec_res = self.vector_only_retrieve(
            query,
            embedder,
            top_k=top_k,
            min_similarity=min_similarity,
            role=role,
        )

        # Semillas: entidades mencionadas explícitamente en la consulta (o Top-2 vectorial si la consulta no nombra entidades)
        allowed_chunk_ids = {cid for cid, ch in self.chunks.items() if ch.classification in allowed}
        q_vec = embedder.embed(query)
        query_tokens = _normalized_tokens(query)
        query_entities = [
            e.entity_id
            for e in match_entities_in_text(query)
            if e.entity_id in self.entities and (self.entity_to_chunks.get(e.entity_id, set()) & allowed_chunk_ids)
        ]
        seed_set: list[str] = list(dict.fromkeys(query_entities))
        if not seed_set:
            for ch in vec_res.chunks[:2]:
                for eid in ch.mentioned_entities:
                    if eid not in seed_set:
                        seed_set.append(eid)

        # Si ni la búsqueda vectorial ni las entidades semilla encuentran evidencia autorizada -> abstención segura
        if not vec_res.chunks and not seed_set:
            return RetrievalResult(query=query, strategy="hybrid_graphrag", chunks=[], triples=[], seed_entities=[])

        # Expansión BFS acotada de 1..max_hops respetando RBAC en cada arista (previene fuga multi-salto OWASP LLM06)
        visited_depth: dict[str, int] = {eid: 0 for eid in seed_set}
        node_path_score: dict[str, float] = {eid: 1.0 for eid in seed_set}
        queue: deque[tuple[str, int]] = deque((eid, 0) for eid in seed_set)
        collected_triples: dict[tuple[str, str, str, str], RetrievedTriple] = {}
        graph_chunk_boost: dict[str, float] = defaultdict(float)
        rel_hint_tokens: dict[str, set[str]] = {
            rtype: _normalized_tokens(hint) for rtype, hint in RELATION_SEMANTIC_HINTS.items()
        }

        while queue:
            cur_id, depth = queue.popleft()
            if depth >= max_hops:
                continue
            cur_path = node_path_score.get(cur_id, 0.25)
            for rel in self.adj.get(cur_id, []):
                if rel.source_chunk_id not in allowed_chunk_ids:
                    continue
                other_id = rel.target_id if rel.source_id == cur_id else rel.source_id
                hop_dist = depth + 1
                tkey = (rel.source_id, rel.relation_type, rel.target_id, rel.source_chunk_id)
                if tkey not in collected_triples or hop_dist < collected_triples[tkey].hop_distance:
                    src_e = self.entities[rel.source_id]
                    tgt_e = self.entities[rel.target_id]
                    collected_triples[tkey] = RetrievedTriple(
                        source_id=src_e.entity_id,
                        source_name=src_e.name,
                        source_type=src_e.entity_type,
                        relation_type=rel.relation_type,
                        target_id=tgt_e.entity_id,
                        target_name=tgt_e.name,
                        target_type=tgt_e.entity_type,
                        confidence=rel.confidence,
                        source_chunk_id=rel.source_chunk_id,
                        hop_distance=hop_dist,
                    )
                # Ponderación path-aware guiada por relevancia semántica de las aristas recorridas + similitud del chunk
                hint_overlap = len(query_tokens & rel_hint_tokens.get(rel.relation_type, set()))
                edge_relevance = 0.20 + (1.5 * float(hint_overlap))
                step_score = cur_path * edge_relevance * rel.confidence
                chunk_sim = max(0.0, cosine_similarity(q_vec, self.embeddings.get(rel.source_chunk_id, [])))
                chunk_boost = step_score * (0.35 + chunk_sim) / float(hop_dist)
                if chunk_boost > graph_chunk_boost[rel.source_chunk_id]:
                    graph_chunk_boost[rel.source_chunk_id] = chunk_boost
                propagated = min(step_score, 8.0)
                if propagated > node_path_score.get(other_id, 0.0):
                    node_path_score[other_id] = propagated
                if other_id not in visited_depth:
                    visited_depth[other_id] = hop_dist
                    queue.append((other_id, hop_dist))

        # Reciprocal Rank Fusion (RRF, k=60) combinando ranking vectorial + evidencia semántica del grafo
        rrf_scores: dict[str, float] = defaultdict(float)
        sources: dict[str, set[str]] = defaultdict(set)
        for rank, ch in enumerate(vec_res.chunks, start=1):
            rrf_scores[ch.chunk_id] += 1.0 / (60.0 + rank)
            sources[ch.chunk_id].add("vector")

        ranked_graph_cids = sorted(graph_chunk_boost.items(), key=lambda kv: (-kv[1], kv[0]))
        for rank, (cid, _boost) in enumerate(ranked_graph_cids, start=1):
            if cid in self.chunks:
                rrf_scores[cid] += 1.0 / (60.0 + rank)
                sources[cid].add("graph")

        # Retornar chunks fusionados respetando estrictamente el presupuesto top_k
        max_fused = max(0, int(top_k))
        fused_ids = sorted(rrf_scores.keys(), key=lambda cid: (-rrf_scores[cid], cid))[:max_fused]
        fused_chunks: list[RetrievedChunk] = []
        for cid in fused_ids:
            ch = self.chunks[cid]
            src_tags = sources[cid]
            src_label = "hybrid_rrf" if len(src_tags) > 1 else ("vector" if "vector" in src_tags else "graph_expansion")
            fused_chunks.append(
                RetrievedChunk(
                    chunk_id=ch.chunk_id,
                    doc_id=ch.doc_id,
                    doc_title=ch.doc_title,
                    text=ch.text,
                    score=round(rrf_scores[cid], 5),
                    retrieval_source=src_label,
                    mentioned_entities=sorted(self.chunk_to_entities.get(cid, set())),
                )
            )

        ordered_triples = rank_triples_for_query(
            list(collected_triples.values()),
            query,
            embedder,
            self.embeddings,
        )
        return RetrievalResult(
            query=query,
            strategy="hybrid_graphrag",
            chunks=fused_chunks,
            triples=ordered_triples,
            seed_entities=seed_set,
        )
