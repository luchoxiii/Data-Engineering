// ============================================================================
// Neo4j 5.26 — Hybrid GraphRAG Retrieval: Vector Search + Expansión Multi-Salto
// ============================================================================

// 1. Búsqueda vectorial sobre Chunk (Neo4j cosine score=(1+cos)/2 -> normalizado a [-1,1]) + filtro RBAC + oversampling amplio
WITH CASE WHEN toInteger($top_k) * 10 < 50 THEN 50 ELSE toInteger($top_k) * 10 END AS candidate_k
CALL db.index.vector.queryNodes('chunk_embedding_idx', candidate_k, $query_embedding)
YIELD node AS chunk, score
WITH chunk, (score * 2.0 - 1.0) AS cosine_score
WHERE cosine_score >= $min_similarity
  AND coalesce(chunk.classification, 'confidential') IN $allowed_classifications
MATCH (d:Document)-[:HAS_CHUNK]->(chunk)
OPTIONAL MATCH (chunk)-[:MENTIONS]->(ent:Entity)
RETURN
    chunk.chunk_id AS chunk_id,
    d.doc_id AS doc_id,
    d.title AS doc_title,
    chunk.text AS text,
    round(cosine_score, 4) AS vector_score,
    collect(DISTINCT ent.entity_id) AS mentioned_entities
ORDER BY vector_score DESC, chunk_id ASC
LIMIT toInteger($top_k);

// 2. Expansión de Grafo Multi-Salto (1..3 saltos) con RBAC estricto pre-calculado y anti-ciclos (OWASP LLM06)
MATCH (chk:Chunk)
WHERE coalesce(chk.classification, 'confidential') IN $allowed_classifications
WITH collect(chk.chunk_id) AS allowed_chunk_ids
MATCH (seed:Entity)
WHERE seed.entity_id IN $seed_entity_ids
MATCH path = (seed)-[rels:RELATED_TO*1..3]-(neighbor:Entity)
WHERE seed <> neighbor
  AND ALL(r IN rels WHERE r.source_chunk_id IN allowed_chunk_ids)
WITH rels, length(path) AS path_len
UNWIND rels AS rel
WITH startNode(rel) AS src, rel, endNode(rel) AS tgt, min(path_len) AS hop_distance
MATCH (ev_doc:Document)-[:HAS_CHUNK]->(ev:Chunk {chunk_id: rel.source_chunk_id})
WHERE coalesce(ev.classification, 'confidential') IN $allowed_classifications
RETURN
    src.entity_id AS source_id,
    src.name AS source_name,
    src.entity_type AS source_type,
    rel.relation_type AS relation_type,
    tgt.entity_id AS target_id,
    tgt.name AS target_name,
    tgt.entity_type AS target_type,
    rel.confidence AS confidence,
    rel.source_chunk_id AS source_chunk_id,
    hop_distance,
    ev.doc_id AS evidence_doc_id,
    ev_doc.title AS evidence_doc_title,
    coalesce(ev.text, '') AS evidence_text
ORDER BY hop_distance ASC, confidence DESC, source_chunk_id ASC
LIMIT toInteger($max_triples);
