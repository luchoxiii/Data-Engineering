# 22. Hybrid GraphRAG with Neo4j 5 (Vector Index + Multi-Hop Knowledge Graph)

> **Idioma / Language:** [Español](README.md) | **English**

AI / Graph specialization project (`projects/extras/data-science/`) implementing a **Hybrid GraphRAG** architecture that combines **vector semantic search** (`Neo4j 5 Vector Index`) with **multi-hop Knowledge Graph expansion** built from schema-validated extraction—returning strictly grounded answers with **verifiable `[DOC-xxx#Cxx]` citations**, safe abstention (`INSUFFICIENT_EVIDENCE`), and a quantitative **Vector-Only RAG vs Hybrid GraphRAG** evaluation benchmark.

Includes a **zero-cost deterministic local engine (`GRAPHRAG_MODE=memory`)**, a **production Neo4j 5.26 Vector Index adapter (`GRAPHRAG_MODE=neo4j`)**, **OWASP LLM01 (Prompt Injection)** defense, **PII redaction & Rust-accelerated `SHA-256` hashing**, anti-SSRF (`CWE-918`) protection, and **Docker & Podman reproducibility**.

---

## Architecture Pattern

**Hybrid GraphRAG Architecture (OWASP LLM01/PII Guards → JSON-Schema Validated KG Extraction → Neo4j 5 Vector Index + Knowledge Graph → Hybrid Multi-Hop Retrieval + RRF → Citation-Grounded Synthesis & Evaluation)**

```text
Technical Docs / Runbooks / Postmortems
        │
        ▼  (OWASP LLM01 Anti-Injection + PII Redaction + Author SHA-256)
   Quarantine (graphrag_quarantine.csv)  |  Clean Chunks + L2 Embeddings
                                         │
        ┌────────────────────────────────┴────────────────────────────────┐
        ▼                                                                 ▼
  Neo4j 5 Vector Index (cosine)                          Validated Knowledge Graph
  `chunk_embedding_idx`                                  (`kg_extraction_v1.schema.json`)
        │                                                                 │
        └──────────────────▶ Hybrid Retrieval + RRF (1..3 hops) ◀─────────┘
                                         │
                                         ▼
              Grounded Synthesis with `[DOC-xxx#Cxx]` Citations or `INSUFFICIENT_EVIDENCE`
                                         │
                                         ▼
              Vector-Only vs Hybrid GraphRAG Benchmark + SQLite WAL Audit
```

### Why This Architecture?
- **Breaks the pure-vector RAG ceiling on multi-hop questions:** in the built-in benchmark, Vector-Only achieves `25.0%` multi-hop recall vs **`100.0%` for Hybrid GraphRAG** (`100.0%` citation faithfulness and `100.0%` safe abstention) by traversing validated `1..3`-hop entity chains.
- **OWASP LLM01 / LLM06 & RBAC by design:** quarantines Prompt/Cypher Injection before indexing, enforces classification-based RBAC (`allowed_chunk_ids`) on every edge of every traversal, and prunes orphaned `:Entity` nodes on re-ingest.
- **Production Cloud LLM & Neo4j AuraDB readiness:** automatically switches to `api-key` auth for **Azure OpenAI** and `Bearer` auth for **OpenAI / GCP Vertex AI / AWS Bedrock gateways**, while blocking cloud metadata SSRF (`169.254.169.254`, `metadata.google.internal`).

---

## Key Deliverables

- **Strict Schema & Neo4j 5.26 Cypher Scripts (`schemas/` + `cypher/`):**
  - [kg_extraction_v1.schema.json](schemas/kg_extraction_v1.schema.json): strict extraction contract (`additionalProperties: false`) enforcing allowed entity/relation types and confidence bounds.
  - [01_constraints_and_vector_index.cypher](cypher/01_constraints_and_vector_index.cypher): `UNIQUE` constraints, `FULLTEXT` index, and native **Neo4j 5 Vector Index** (`chunk_embedding_idx`, `cosine`).
  - [02_ingest_chunks_and_kg.cypher](cypher/02_ingest_chunks_and_kg.cypher): atomic idempotent ingestion (`execute_write`) with `doc_id` cleanup, `db.create.setNodeVectorProperty`, and `orphan_entities_removed` pruning.
  - [03_hybrid_vector_graph_retrieval.cypher](cypher/03_hybrid_vector_graph_retrieval.cypher): RBAC-oversampled `db.index.vector.queryNodes` + multi-hop `RELATED_TO*1..3` traversal with pre-computed `allowed_chunk_ids` and anti-cycle guard (`seed <> neighbor`).
  - [04_kg_audit_and_analytics.cypher](cypher/04_kg_audit_and_analytics.cypher): KG coverage, architectural degree hubs, and orphan chunk auditing.
- **Python Engine, Evaluator & Security (`src/graphrag_neo4j/`):**
  - `extractor.py`, `embeddings.py`, `graphrag_engine.py`, `synthesizer.py`, `evaluator.py`, `neo4j_adapter.py`, `security.py`, `validator.py`, and `pipeline.py`.
- **Hardened Stack & Docs:** [docs/GRAPHRAG_ARCHITECTURE.md](docs/GRAPHRAG_ARCHITECTURE.md), [compose.yaml](compose.yaml) (Neo4j 5.26 `user: "7474:7474"`, `cap_drop: [ALL]`, `127.0.0.1`), rootless OCI [Containerfile](Containerfile) (`USER appuser`), and [scripts/deploy_graphrag.ps1](scripts/deploy_graphrag.ps1).

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Audit Vector Index Cypher, JSON Schema, Neo4j 5 Compose, and OWASP controls (10 checks)
graphrag-neo4j --validate-graphrag

# 2. Answer 3-hop query & run Vector-Only vs Hybrid GraphRAG evaluation benchmark
graphrag-neo4j --evaluate --json-summary

# 3. Ask a custom question with verifiable citations
graphrag-neo4j --ask "Which team owns the runbook that mitigated INC-402 Watermark Lag?" --json-summary

# 4. Run functional, multi-hop evaluation, and OWASP LLM01 security test suite
pytest -v -W error
```

---

## Live Neo4j 5 Deployment (Docker / Podman)

```powershell
$env:NEO4J_AUTH = "neo4j/YourStrongPass123!"
.\scripts\deploy_graphrag.ps1 -Target local-compose -ContainerCli podman

pip install -e ".[neo4j]"
$env:NEO4J_PASSWORD = "YourStrongPass123!"
graphrag-neo4j --mode neo4j --evaluate --json-summary
```

### Rootless OCI Container & Wheel Build (Docker or Podman)
```bash
# Build self-contained wheel (bundles cypher/*.cypher and JSON Schema)
python -m pip wheel --no-deps --no-build-isolation .

# Build and audit rootless OCI image (non-editable compiled install)
podman build -f Containerfile -t graphrag-neo4j:latest .
podman run --rm graphrag-neo4j:latest --validate-graphrag
```

---

## Multi-Cloud Integration (Neo4j AuraDB · Azure OpenAI · GCP Vertex · AWS)

| Cloud Provider | Environment Variables | Security & Integration Details |
| :--- | :--- | :--- |
| **Neo4j AuraDB (AWS / GCP / Azure)** | `GRAPHRAG_MODE=neo4j`, `NEO4J_URI=neo4j+s://<id>.databases.neo4j.io` | Uses managed `execute_write()`, zero-norm cosine vector guard, `CALL db.awaitIndexes(300)`, and `max_connection_lifetime=300s`. |
| **Azure OpenAI** | `LLM_MODE=openai_compatible`, `LLM_ENDPOINT_URL=https://<res>.openai.azure.com/openai/deployments/<dep>/chat/completions?api-version=2024-06-01`, `LLM_API_KEY=<key>` | `synthesizer.py` detects `*.openai.azure.com` / `*.cognitiveservices.azure.com` and automatically sends the **`api-key`** header. |
| **GCP Vertex AI / OpenAI / AWS Bedrock Gateway** | `LLM_MODE=openai_compatible`, `LLM_ENDPOINT_URL=https://...`, `LLM_API_KEY=<token>` | Sends `Authorization: Bearer <token>`, enforces HTTPS, and blocks `CWE-918` SSRF to private IPs, `169.254.169.254`, and `metadata.google.internal`. |
| **Cloud Containers (ECS / Cloud Run / ACA)** | `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, `AUDIT_DB_PATH=/tmp/audit.db` | Cypher scripts and JSON Schema ship inside the wheel (`importlib.resources`) with `wal_checkpoint(TRUNCATE)` on close. |

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
