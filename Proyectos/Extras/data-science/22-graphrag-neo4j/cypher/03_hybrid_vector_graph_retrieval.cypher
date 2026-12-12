// ============================================================================
// Neo4j 5.26 — Hybrid GraphRAG Retrieval: Vector Search + Expansión Multi-Salto
// ============================================================================

// 1. Búsqueda vectorial sobre Chunk (cosine similarity) filtrada por clasificación RBAC
CALL db.index.vector.queryNodes('chunk_embedding_idx', $top_k, $query_embedding)
YIELD node AS chunk, score
WHERE score >= $min_similarity
  AND coalesce(chunk.classification, 'internal') IN $allowed_classifications
MATCH (d:Document)-[:HAS_CHUNK]->(chunk)
OPTIONAL MATCH (chunk)-[:MENTIONS]->(ent:Entity)
RETURN
    chunk.chunk_id AS chunk_id,
    d.doc_id AS doc_id,
    d.title AS doc_title,
    chunk.text AS text,
    round(score, 4) AS vector_score,
    collect(DISTINCT ent.entity_id) AS mentioned_entities
ORDER BY vector_score DESC, chunk_id ASC;

// 2. Expansión de Grafo Multi-Salto (1..3 saltos) desde entidades semilla con hop_distance real y citas
MATCH (seed:Entity)
WHERE seed.entity_id IN $seed_entity_ids
MATCH path = (seed)-[rels:RELATED_TO*1..3]-(neighbor:Entity)
WITH path, rels, length(path) AS path_len
UNWIND rels AS rel
WITH startNode(rel) AS src, rel, endNode(rel) AS tgt, min(path_len) AS hop_distance
OPTIONAL MATCH (ev:Chunk {chunk_id: rel.source_chunk_id})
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
    coalesce(ev.text, '') AS evidence_text
ORDER BY hop_distance ASC, confidence DESC, source_chunk_id ASC
LIMIT $max_triples;
