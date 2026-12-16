# Arquitectura Hybrid GraphRAG con Neo4j 5 (`22-graphrag-neo4j`)

## 1. Flujo de Datos y Recuperación Híbrida

```mermaid
flowchart LR
    DOCS["Documentos Técnicos / Runbooks"] --> GUARD["Guardas PII + Anti-Prompt-Injection<br/>(OWASP LLM01 / SHA-256)"]
    GUARD --> CHUNK["Chunking Determinístico + Embeddings<br/>(local_hash 128d / sentence-transformers)"]
    GUARD --> EXT["Extracción Estructurada Validada<br/>(kg_extraction_v1.schema.json)"]
    CHUNK --> NEO_VEC["Neo4j 5 Vector Index<br/>(chunk_embedding_idx · cosine)"]
    EXT --> NEO_KG["Neo4j 5 Knowledge Graph<br/>(Entity -[:RELATED_TO]-> Entity)"]
    NEO_VEC --> HYBRID["Hybrid Retrieval + RRF<br/>(Vector Top-K + Expansión 1..2 Saltos)"]
    NEO_KG --> HYBRID
    HYBRID --> SYNTH["Síntesis Grounded con Citas Exactas<br/>([DOC-xxx#Cxx] o Abstención)"]
    SYNTH --> EVAL["Evaluador Vector-Only vs Hybrid GraphRAG<br/>(Recall@K · MRR · Multi-Hop · Faithfulness)"]
```

## 2. Por qué Hybrid GraphRAG supera a Vector-Only RAG en Preguntas Multi-Salto

En preguntas indirectas de 2 o 3 saltos (por ejemplo: *"¿Qué equipo es dueño de la política de cumplimiento que gobierna el almacén del servicio de pagos?"*):
- **Vector-Only RAG** recupera el chunk que describe el servicio de pagos y su almacén (`Service → STORES_IN → DataStore`), pero el chunk que mapea la política hacia el equipo responsable (`CompliancePolicy → OWNED_BY → Team`) comparte pocas palabras con la pregunta y queda fuera del Top-K vectorial.
- **Hybrid GraphRAG** extrae las entidades semilla de los chunks vectoriales y expande **1..2 saltos en Neo4j** (`Service → DataStore → CompliancePolicy → Team`), trayendo tanto los triples exactos como los chunks fuente `[DOC-xxx#Cxx]` necesarios para responder con **100% de trazabilidad y citas verificables**.

## 3. Controles de Seguridad y Gobernanza (OWASP LLM Top 10 & CWE)

- **OWASP LLM01 (Prompt Injection):** detección y envío a cuarentena de instrucciones maliciosas embebidas en documentos (`ignore previous instructions`, `reveal system prompt`, `DETACH DELETE`).
- **Validación de Esquema Estricto:** toda extracción de entidades/relaciones se valida contra `schemas/kg_extraction_v1.schema.json` (`additionalProperties: false`, tipos permitidos y `confidence >= 0.5`).
- **Protección PII:** correos y teléfonos se redactan antes del chunking/embedding (`[REDACTED_EMAIL]`, `[REDACTED_PHONE]`) y los autores se pseudonimizan con `SHA-256` (acelerado con `portfolio_fast_core` en Rust).
- **Abstención segura (Anti-Alucinación):** cuando ninguna evidencia supera `MIN_SIMILARITY_THRESHOLD`, el sintetizador responde explícitamente `INSUFFICIENT_EVIDENCE` sin inventar citas ni hechos.
- **CWE-943 / CWE-1236 / CWE-22 / CWE-78:** consultas Cypher 100% parametrizadas (`$chunks`, `$triples`, `$query_embedding`), sanitización CSV en exportaciones, contención de rutas y script de despliegue con `[ValidatePattern]`.
