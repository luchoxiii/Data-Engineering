// ============================================================================
// Neo4j 5.26 — Auditoría de Cobertura, Hubs y Calidad del Grafo de Conocimiento
// ============================================================================

// 1. Conteo general del Grafo de Conocimiento y Chunks indexados (seguro incluso con grafo vacío)
RETURN
    COUNT { (:Document) } AS documents,
    COUNT { (:Chunk) } AS chunks,
    COUNT { (:Entity) } AS entities,
    COUNT { (:Chunk)-[:MENTIONS]->(:Entity) } AS mentions,
    COUNT { ()-[:RELATED_TO]->() } AS relations;

// 2. Entidades con mayor centralidad de grado (hubs arquitectónicos)
MATCH (e:Entity)-[r:RELATED_TO]-()
RETURN
    e.entity_id AS entity_id,
    e.name AS name,
    e.entity_type AS entity_type,
    count(r) AS degree
ORDER BY degree DESC, entity_id ASC
LIMIT 15;

// 3. Auditoría de chunks sin menciones de entidades (posibles brechas de extracción)
MATCH (c:Chunk)
WHERE NOT (c)-[:MENTIONS]->(:Entity)
RETURN c.chunk_id AS orphan_chunk_id, c.doc_id AS doc_id
ORDER BY orphan_chunk_id ASC;
