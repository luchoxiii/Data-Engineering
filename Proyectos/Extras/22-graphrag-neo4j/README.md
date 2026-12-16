# 22. Hybrid GraphRAG con Neo4j 5 (Vector Index + Knowledge Graph Multi-Salto)

> **Idioma / Language:** **Español** | [English](README.en.md)

Proyecto de especialización en **IA / Grafos (`projects/extras/data-science/`)** que implementa una arquitectura **Hybrid GraphRAG** combinando **búsqueda semántica vectorial** (`Neo4j 5 Vector Index`) con **expansión multi-salto sobre un Grafo de Conocimiento** extraído y validado por esquema estricto, devolviendo respuestas ancladas con **citas verificables `[DOC-xxx#Cxx]`**, **abstención segura** ante falta de evidencia y un **evaluador cuantitativo Vector-Only RAG vs Hybrid GraphRAG**.

Incluye **motor local determinístico sin costo (`GRAPHRAG_MODE=memory`)**, **adaptador productivo Neo4j 5.26 Vector Index (`GRAPHRAG_MODE=neo4j`)**, defensa contra **OWASP LLM01 (Prompt Injection)**, redacción **PII (`SHA-256` acelerado en Rust)**, protección anti-SSRF (`CWE-918`) y **reproducibilidad total en Docker y Podman**.

---

## Tipo de arquitectura

**Hybrid GraphRAG Architecture (Guardas OWASP LLM01/PII → Extracción KG Validada por JSON Schema → Neo4j 5 Vector Index + Knowledge Graph → Retrieval Híbrido Multi-Salto + RRF → Síntesis con Citas Verificables y Evaluación)**

```text
Documentos Técnicos / Runbooks / Postmortems
        │
        ▼  (OWASP LLM01 Anti-Injection + Redacción PII + Autor SHA-256)
   Cuarentena (graphrag_quarantine.csv)  |  Chunks Limpios + Embeddings L2
                                         │
        ┌────────────────────────────────┴────────────────────────────────┐
        ▼                                                                 ▼
  Neo4j 5 Vector Index (cosine)                          Knowledge Graph Validado
  `chunk_embedding_idx`                                  (`kg_extraction_v1.schema.json`)
        │                                                                 │
        └──────────────────▶ Hybrid Retrieval + RRF (1..3 saltos) ◀───────┘
                                         │
                                         ▼
              Síntesis Grounded con Citas `[DOC-xxx#Cxx]` o `INSUFFICIENT_EVIDENCE`
                                         │
                                         ▼
              Benchmark Vector-Only vs Hybrid GraphRAG + Auditoría SQLite WAL
```

### ¿Por qué esta arquitectura?
- **Supera el techo del RAG vectorial puro en preguntas multi-salto:** en el benchmark del proyecto, Vector-Only logra `25.0%` de recall multi-salto frente a **`100.0%` en Hybrid GraphRAG** (`100.0%` fidelidad de citas y `100.0%` abstención segura), al recorrer explícitamente relaciones validadas (`1..3` saltos).
- **Seguridad OWASP LLM01 / LLM06 y RBAC por diseño:** bloquea *Prompt/Cypher Injection* antes de indexar, aplica control de acceso por clasificación (`allowed_chunk_ids`) en cada arista del camino multi-salto y poda nodos `:Entity` huérfanos tras re-ingesta.
- **Compatibilidad real con nubes LLM y Neo4j AuraDB:** soporta autenticación `api-key` para **Azure OpenAI** y `Bearer` para **OpenAI / GCP Vertex AI / AWS Bedrock Gateway**, con bloqueo anti-SSRF hacia metadatos cloud (`169.254.169.254`, `metadata.google.internal`).

---

## Entregables implementados

- **Esquema estricto y scripts Neo4j 5.26 (`schemas/` + `cypher/`):**
  - [kg_extraction_v1.schema.json](schemas/kg_extraction_v1.schema.json): contrato estricto (`additionalProperties: false`) para entidades, relaciones tipadas y umbrales de confianza.
  - [01_constraints_and_vector_index.cypher](cypher/01_constraints_and_vector_index.cypher): constraints `UNIQUE`, índice `FULLTEXT` y **Vector Index nativo Neo4j 5** (`chunk_embedding_idx`, `cosine`).
  - [02_ingest_chunks_and_kg.cypher](cypher/02_ingest_chunks_and_kg.cypher): ingesta idempotente atómica (`execute_write`) con limpieza por `doc_id`, `db.create.setNodeVectorProperty` y poda `orphan_entities_removed`.
  - [03_hybrid_vector_graph_retrieval.cypher](cypher/03_hybrid_vector_graph_retrieval.cypher): `db.index.vector.queryNodes` con oversampling RBAC + expansión multi-salto `RELATED_TO*1..3` con `allowed_chunk_ids` pre-calculados y guarda anti-ciclos (`seed <> neighbor`).
  - [04_kg_audit_and_analytics.cypher](cypher/04_kg_audit_and_analytics.cypher): auditoría de cobertura, hubs arquitectónicos y detección de chunks huérfanos.
- **Motor Python, Evaluador y Seguridad (`src/graphrag_neo4j/`):**
  - `extractor.py`, `embeddings.py`, `graphrag_engine.py`, `synthesizer.py`, `evaluator.py`, `neo4j_adapter.py`, `security.py`, `validator.py` y `pipeline.py`.
- **Stack endurecido y documentación:** [docs/GRAPHRAG_ARCHITECTURE.md](docs/GRAPHRAG_ARCHITECTURE.md), [compose.yaml](compose.yaml) (Neo4j 5.26 `user: "7474:7474"`, `cap_drop: [ALL]`, `127.0.0.1`), [Containerfile](Containerfile) rootless (`USER appuser`) y [scripts/deploy_graphrag.ps1](scripts/deploy_graphrag.ps1).

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Auditar Vector Index Cypher, JSON Schema, Compose Neo4j 5 y OWASP (10 controles)
graphrag-neo4j --validate-graphrag

# 2. Responder pregunta multi-salto (3 saltos) y ejecutar benchmark Vector-Only vs Hybrid GraphRAG
graphrag-neo4j --evaluate --json-summary

# 3. Consultar una pregunta personalizada con citas verificables
graphrag-neo4j --ask "¿Qué equipo mantiene el runbook que mitigó el incidente INC-402 Watermark Lag?" --json-summary

# 4. Ejecutar suite de pruebas funcionales, multi-salto y seguridad OWASP LLM01
pytest -v -W error
```

---

## Ejecución con Neo4j 5 real (Docker / Podman)

```powershell
$env:NEO4J_AUTH = "neo4j/TuClaveSegura123!"
.\scripts\deploy_graphrag.ps1 -Target local-compose -ContainerCli podman

pip install -e ".[neo4j]"
$env:NEO4J_PASSWORD = "TuClaveSegura123!"
graphrag-neo4j --mode neo4j --evaluate --json-summary
```

### Contenedor OCI rootless y compilación Wheel (Docker o Podman)
```bash
# Compilar wheel autocontenido (empaqueta cypher/*.cypher y schema JSON)
python -m pip wheel --no-deps --no-build-isolation .

# Construir y auditar imagen OCI rootless (instalación compilada no-editable)
podman build -f Containerfile -t graphrag-neo4j:latest .
podman run --rm graphrag-neo4j:latest --validate-graphrag
```

---

## Integración Multi-Cloud (Neo4j AuraDB · Azure OpenAI · GCP Vertex · AWS)

| Proveedor Cloud | Variables de entorno | Detalle de integración y seguridad |
| :--- | :--- | :--- |
| **Neo4j AuraDB (AWS / GCP / Azure)** | `GRAPHRAG_MODE=neo4j`, `NEO4J_URI=neo4j+s://<id>.databases.neo4j.io` | Usa `execute_write()`, guarda anti-vector-nulo para índice coseno Neo4j 5.26, `CALL db.awaitIndexes(300)` y `max_connection_lifetime=300s`. |
| **Azure OpenAI** | `LLM_MODE=openai_compatible`, `LLM_ENDPOINT_URL=https://<res>.openai.azure.com/openai/deployments/<dep>/chat/completions?api-version=2024-06-01`, `LLM_API_KEY=<key>` | `synthesizer.py` detecta `*.openai.azure.com` / `*.cognitiveservices.azure.com` y envía automáticamente el encabezado **`api-key`**. |
| **GCP Vertex AI / OpenAI / AWS Bedrock Gateway** | `LLM_MODE=openai_compatible`, `LLM_ENDPOINT_URL=https://...`, `LLM_API_KEY=<token>` | Envía `Authorization: Bearer <token>`, exige HTTPS y bloquea SSRF (`CWE-918`) hacia IPs privadas, `169.254.169.254` y `metadata.google.internal`. |
| **Contenedores Cloud (ECS / Cloud Run / ACA)** | `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, `AUDIT_DB_PATH=/tmp/audit.db` | Los scripts Cypher y el JSON Schema viajan embebidos en el wheel (`importlib.resources`) con `wal_checkpoint(TRUNCATE)` al cierre. |

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
