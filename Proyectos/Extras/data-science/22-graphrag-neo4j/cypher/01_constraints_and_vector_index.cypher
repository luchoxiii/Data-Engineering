// ============================================================================
// Neo4j 5.26 — Constraints, Índices RBAC/Relación, Fulltext y Vector Index nativo
// Soporta dimensiones parametrizadas (128 en local_hash, 384 en MiniLM).
// ============================================================================

CREATE CONSTRAINT document_id_unique IF NOT EXISTS
FOR (d:Document) REQUIRE d.doc_id IS UNIQUE;

CREATE CONSTRAINT chunk_id_unique IF NOT EXISTS
FOR (c:Chunk) REQUIRE c.chunk_id IS UNIQUE;

CREATE CONSTRAINT entity_id_unique IF NOT EXISTS
FOR (e:Entity) REQUIRE e.entity_id IS UNIQUE;

CREATE INDEX entity_type_idx IF NOT EXISTS
FOR (e:Entity) ON (e.entity_type);

CREATE INDEX chunk_classification_idx IF NOT EXISTS
FOR (c:Chunk) ON (c.classification);

CREATE INDEX rel_source_chunk_idx IF NOT EXISTS
FOR ()-[r:RELATED_TO]-() ON (r.source_chunk_id);

CREATE FULLTEXT INDEX entity_name_ft_idx IF NOT EXISTS
FOR (e:Entity) ON EACH [e.name, e.entity_id];

CREATE VECTOR INDEX chunk_embedding_idx IF NOT EXISTS
FOR (c:Chunk) ON (c.embedding)
OPTIONS {
    indexConfig: {
        `vector.dimensions`: 128,
        `vector.similarity_function`: 'cosine'
    }
};

// Esperar a que todos los índices (incluido chunk_embedding_idx) pasen a estado ONLINE
CALL db.awaitIndexes(300);
