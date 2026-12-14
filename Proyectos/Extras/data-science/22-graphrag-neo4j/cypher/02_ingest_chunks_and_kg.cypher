// ============================================================================
// Neo4j 5.26 — Ingesta idempotente atómica de Chunks + Vectores + KG
// Limpia chunks/triples obsoletos por doc_id y poda entidades huérfanas.
// Cero concatenación de strings (CWE-943). PII redactada antes de indexar.
// ============================================================================

// 0. Limpieza previa de relaciones y chunks obsoletos para los documentos re-ingeridos ($doc_ids)
UNWIND $doc_ids AS did
OPTIONAL MATCH ()-[old_r:RELATED_TO]->()
WHERE old_r.source_chunk_id STARTS WITH did + '#'
DELETE old_r
WITH DISTINCT did
OPTIONAL MATCH (d:Document {doc_id: did})-[:HAS_CHUNK]->(old_c:Chunk)
DETACH DELETE old_c
RETURN count(DISTINCT did) AS docs_cleaned;

// 1. Ingesta idempotente de Documentos y Chunks con embeddings vectoriales ($chunks)
UNWIND $chunks AS row
MERGE (d:Document {doc_id: row.doc_id})
ON CREATE SET
    d.title = row.doc_title,
    d.domain = row.domain,
    d.author_sha256 = row.author_sha256,
    d.updated_utc = row.updated_utc
ON MATCH SET
    d.title = row.doc_title,
    d.domain = row.domain,
    d.author_sha256 = row.author_sha256,
    d.updated_utc = row.updated_utc

MERGE (c:Chunk {chunk_id: row.chunk_id})
ON CREATE SET
    c.doc_id = row.doc_id,
    c.chunk_index = toInteger(row.chunk_index),
    c.classification = row.classification,
    c.text = row.text
ON MATCH SET
    c.doc_id = row.doc_id,
    c.chunk_index = toInteger(row.chunk_index),
    c.classification = row.classification,
    c.text = row.text

MERGE (d)-[:HAS_CHUNK]->(c)
WITH c, row
CALL db.create.setNodeVectorProperty(c, 'embedding', row.embedding)
RETURN count(c) AS chunks_loaded;

// 2. Ingesta idempotente de Entidades y enlaces Chunk -[:MENTIONS]-> Entity ($mentions)
UNWIND $mentions AS row
MERGE (e:Entity {entity_id: row.entity_id})
ON CREATE SET
    e.name = row.name,
    e.entity_type = row.entity_type
ON MATCH SET
    e.name = row.name,
    e.entity_type = row.entity_type
WITH e, row
MATCH (c:Chunk {chunk_id: row.chunk_id})
MERGE (c)-[:MENTIONS]->(e)
RETURN count(e) AS mentions_loaded;

// 3. Ingesta idempotente de Triples validados del Grafo de Conocimiento ($triples)
UNWIND $triples AS row
MATCH (src:Entity {entity_id: row.source_id})
MATCH (tgt:Entity {entity_id: row.target_id})
MERGE (src)-[r:RELATED_TO {relation_type: row.relation_type, source_chunk_id: row.source_chunk_id}]->(tgt)
SET r.confidence = toFloat(row.confidence)
RETURN count(r) AS triples_loaded;

// 4. Poda de nodos Entity huérfanos sin menciones ni relaciones tras re-ingesta (integridad referencial KG)
MATCH (orphan:Entity)
WHERE NOT (orphan)<-[:MENTIONS]-(:Chunk)
  AND NOT (orphan)-[:RELATED_TO]-()
DELETE orphan
RETURN count(orphan) AS orphan_entities_removed;
