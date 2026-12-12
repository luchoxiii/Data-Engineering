# Data Science, Graphs, GraphRAG & NLP Specialization (`projects/extras/data-science/`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **3 Data Science specialization projects engineered to production Data Engineering standards (`21`, `22`, `25`)**: graph analytics on **Neo4j 5 + Graph Data Science (`21`)**, hybrid **GraphRAG (`22`)**, and governed **NLP** ticket classification (`25`).

Every implemented project combines a **zero-cost deterministic local engine**, real production integration, **OWASP Top 10 / CWE** security and **PII (`SHA-256`)** pseudonymization, optional native **Rust** acceleration (`portfolio_fast_core` / `orjson`), strict automated testing (`pytest -W error`), and **Docker & Podman reproducibility** via rootless OCI `Containerfile` definitions (`USER appuser`).

> **Current status:** **2/3 projects implemented and verified (`21-neo4j-retail-graph` + `22-graphrag-neo4j`, `41 passed`, `0 warnings`, `20/20` static checks)**; **1 project (`25`)** documented on the roadmap.

---

## Architectural Map (`data-science/`)

```mermaid
flowchart TB
    P21["21. Neo4j Retail Graph Analytics (✅ Implemented)<br/>Idempotent ETL + Quarantine → Neo4j 5 Property Graph<br/>GDS 2.x (Jaccard · Louvain · PageRank) → Hybrid Top-N Recommendations"]
    P22["22. Hybrid GraphRAG with Neo4j (✅ Implemented)<br/>Validated Structured LLM Extraction → Neo4j Vector Index + Knowledge Graph<br/>Multi-Hop Hybrid Retrieval with Citations & Evaluation"]
    P25["25. NLP Ticket Classification (🗓️ Roadmap)<br/>PII Masking → TF-IDF + Calibrated Logistic Regression<br/>Automated Triage + Low-Confidence Human Escalation"]

    P21 --> P22 --> P25
```

---

## Comparison Matrix: Projects, Architecture Used, and Rationale

| # | Project | Status | What It Does | Architecture Used | Why This Architecture Was Chosen | Core Stack | Container / Orchestration |
| :-: | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **21** | [21-neo4j-retail-graph](21-neo4j-retail-graph/README.en.md) | ✅ Implemented (`20 passed`) | Models retail purchases in a property graph, builds weighted co-purchase edges (`CO_PURCHASED`), detects affinity communities (**Louvain**), scores anchor products (**PageRank**), and serves **explainable hybrid Top-N recommendations** with 100% coverage including cold-start users. | **Graph Analytics Pipeline (Idempotent ETL + Quarantine → Neo4j 5 Property Graph → Neo4j GDS 2.x Jaccard / Louvain / PageRank → 3-Stage Hybrid Top-N Cascade)**. | Multi-hop retail relationships (`Customer → Order → Product ← Order ← Peer`) are expensive in relational SQL and opaque in black-box models. A Property Graph with GDS 2.x provides native traversals, strong basket communities (`Q = 0.7050`), and auditable recommendations (collaborative Jaccard → `CO_PURCHASED` cross-sell → PageRank hub). | **Neo4j 5.26**, **Cypher**, **Neo4j GDS 2.x**, **Python 3.11**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | Rootless `Containerfile` + `compose.yaml` Neo4j 5 + APOC/GDS (**Docker** & **Podman**) |
| **22** | [22-graphrag-neo4j](22-graphrag-neo4j/README.en.md) | ✅ Implemented (`21 passed`) | Answers complex multi-hop questions (2–3 hops) combining vector semantic search with a schema-validated knowledge graph, returning verifiable `[DOC-xxx#Cxx]` citations, safe abstention, and a Vector-Only vs Hybrid GraphRAG benchmark. | **Hybrid GraphRAG Architecture (OWASP LLM01/PII Guards → JSON-Schema Validated KG Extraction → Neo4j 5 Vector Index + Knowledge Graph → Hybrid Multi-Hop Retrieval + RRF → Citation-Grounded Synthesis)**. | Pure vector RAG achieved only `25.0%` on multi-hop queries vs **`100.0%` for Hybrid GraphRAG** (`100.0%` citation faithfulness and `100.0%` safe abstention), eliminating hallucinations across indirect entity chains. | **Neo4j 5.26 Vector Index**, **Cypher**, **Python 3.11**, **JSON Schema**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | Rootless `Containerfile` + `compose.yaml` Neo4j 5 Vector Index (**Docker** & **Podman**) |
| **25** | `25-nlp-ticket-classification` | 🗓️ Planned | Classifies Spanish support tickets by category and priority with pre-inference PII masking, calibrated probabilities, and human review routing for low-confidence predictions. | **Governed NLP Inference & Triage Pipeline (PII Masking → TF-IDF Vectorization → Calibrated Linear Classifier → Confidence Gate + Human-in-the-Loop Triage)**. | Maximizes interpretability, low-latency CPU execution, deterministic reproducibility, and privacy compliance (zero PII in features or persisted artifacts), preventing risky automation when model confidence is low. | **Python**, `scikit-learn` (TF-IDF + Logistic Regression), `joblib`, **PII Masking** | Rootless `Containerfile` (**Docker** & **Podman**) |

---

## Detailed Breakdown of Implemented Projects

### 21. Neo4j Retail Graph Analytics ([EN](21-neo4j-retail-graph/README.en.md) | [ES](21-neo4j-retail-graph/README.md))
- **Goal:** Model retail shopping baskets as an idempotent property graph (`Customer`, `Order`, `Product`, `Category`, `Store`) to power graph analytics and explainable personalized recommendations.
- **Architecture Chosen:** *Graph Analytics Pipeline* with dual execution modes:
  - **`GRAPH_MODE=memory`:** zero-cost deterministic local engine with full algorithmic parity (exact Jaccard, multi-pass Louvain, weighted PageRank, and 3-stage hybrid recommendations) + SQLite WAL run audit.
  - **`GRAPH_MODE=neo4j`:** live `neo4j` Bolt/TLS driver (fail-fast without SDK/credentials) executing parameterized Cypher scripts (`cypher/01..04`), modern `gds.graph.project`, `gds.nodeSimilarity.write` (`JACCARD`), `gds.louvain.write`, `gds.pageRank.write`, and live 3-stage hybrid recommendations against Neo4j 5.26.
- **Verified Quality, Security & Metrics:**
  - **OWASP & PII Controls:** deterministic `SHA-256` email hashing (Rust-accelerated via `portfolio_fast_core`), email redaction in quarantine, **CWE-943** (Cypher Injection) prevention, **CWE-1236** CSV sanitization across all exports, **CWE-22** path containment, and hardened `compose.yaml` (`127.0.0.1`, `user: "7474:7474"`, `cap_drop: [ALL]`, `no-new-privileges:true`).
  - **Verified Results:** **`20 passed` (`pytest -W error`, 0 warnings)**, **`10/10` static checks**, **`4` Louvain communities (`Q = 0.7050`)**, **100% Top-5 coverage** (`600` recommendations in `278.8 ms` across `1,200` orders / `120` customers).
- **Primary CLI:** `retail-graph` (`--validate-graph`, `--orders 1200`, `--recommend CUST-0001`, `--top-k 5`, `--mode memory|neo4j`, `--json-summary`).

### 22. Hybrid GraphRAG with Neo4j 5 ([EN](22-graphrag-neo4j/README.en.md) | [ES](22-graphrag-neo4j/README.md))
- **Goal:** Answer multi-hop architecture, governance, and SRE runbook queries by combining cosine vector search with 1–3 hop traversals on a schema-validated Knowledge Graph, enforcing exact `[DOC-xxx#Cxx]` citations and safe abstention when evidence is missing.
- **Architecture Chosen:** *Hybrid GraphRAG Architecture* with dual execution modes (`memory` deterministic local engine and live `neo4j` using `CREATE VECTOR INDEX`, `db.create.setNodeVectorProperty`, and `db.index.vector.queryNodes` + `RELATED_TO*1..N`) and query-guided RRF reranking.
- **Verified Quality, Security & Metrics:**
  - **OWASP LLM01 & CWE Controls:** Prompt Injection & Cypher Injection (`CWE-943`) quarantine, pre-chunking email/phone PII redaction, Rust-accelerated `SHA-256` author hashing, anti-SSRF (`CWE-918`) HTTPS enforcement for external LLMs, and hardened `compose.yaml` (`user: "7474:7474"`, `cap_drop: [ALL]`, `127.0.0.1`).
  - **Verified Results:** **`21 passed` (`pytest -W error`, 0 warnings)**, **`10/10` static checks**, **Multi-Hop Recall `100.0%` vs `25.0%` (Vector-Only)**, **Overall Recall `100.0%` vs `40.0%`**, **Citation Faithfulness `100.0%`**, and **Abstention Accuracy `100.0%`** in `69.8 ms`.
- **Primary CLI:** `graphrag-neo4j` (`--validate-graphrag`, `--evaluate`, `--ask "..."`, `--mode memory|neo4j`, `--max-hops 3`, `--json-summary`).

---

## Reproducibility with Docker and Podman

From any implemented project directory (e.g., `21-neo4j-retail-graph/`):

```bash
# Build rootless OCI image (swap podman for docker if using Docker)
podman build -f Containerfile -t retail-graph:latest .

# Run static architecture & security audit inside the non-root container (USER appuser)
podman run --rm retail-graph:latest --validate-graph

# Start Neo4j 5.26 + APOC + GDS bound strictly to 127.0.0.1 (requires NEO4J_AUTH)
export NEO4J_AUTH="neo4j/YourStrongPass123!"
podman compose -f compose.yaml up -d
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** All projects and documentation in this directory are published under the authorship, supervision, and license of the **luchoxiii/Data-Engineering** repository (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the MIT license terms.
