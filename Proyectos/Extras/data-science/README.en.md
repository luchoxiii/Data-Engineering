# Data Science, Graphs, GraphRAG & NLP Specialization (`projects/extras/data-science/`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **3 Data Science specialization projects engineered to production Data Engineering standards (`21`, `22`, `25`)**: graph analytics on **Neo4j 5 + Graph Data Science (`21`)**, hybrid **GraphRAG (`22`)**, and governed **NLP** ticket classification (`25`).

Every implemented project combines a **zero-cost deterministic local engine**, real production integration, **OWASP Top 10 / CWE** security and **PII (`SHA-256`)** pseudonymization, optional native **Rust** acceleration (`portfolio_fast_core` / `orjson`), strict automated testing (`pytest -W error`), and **Docker & Podman reproducibility** via rootless OCI `Containerfile` definitions (`USER appuser`).

> **Current status:** **1/3 project implemented and verified (`21-neo4j-retail-graph`, `19 passed`, `0 warnings`, `10/10` static checks)**; **2 projects (`22`, `25`)** documented on the roadmap.

---

## Architectural Map (`data-science/`)

```mermaid
flowchart TB
    P21["21. Neo4j Retail Graph Analytics (✅ Implemented)<br/>Idempotent ETL + Quarantine → Neo4j 5 Property Graph<br/>GDS 2.x (Jaccard · Louvain · PageRank) → Hybrid Top-N Recommendations"]
    P22["22. Hybrid GraphRAG with Neo4j (🗓️ Roadmap)<br/>Validated Structured LLM Extraction → Neo4j Vector Index + Knowledge Graph<br/>Multi-Hop Hybrid Retrieval with Citations & Evaluation"]
    P25["25. NLP Ticket Classification (🗓️ Roadmap)<br/>PII Masking → TF-IDF + Calibrated Logistic Regression<br/>Automated Triage + Low-Confidence Human Escalation"]

    P21 --> P22 --> P25
```

---

## Comparison Matrix: Projects, Architecture Used, and Rationale

| # | Project | Status | What It Does | Architecture Used | Why This Architecture Was Chosen | Core Stack | Container / Orchestration |
| :-: | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **21** | [21-neo4j-retail-graph](21-neo4j-retail-graph/README.en.md) | ✅ Implemented (`19 passed`) | Models retail purchases in a property graph, builds weighted co-purchase edges (`CO_PURCHASED`), detects affinity communities (**Louvain**), scores anchor products (**PageRank**), and serves **explainable hybrid Top-N recommendations** with 100% coverage including cold-start users. | **Graph Analytics Pipeline (Idempotent ETL + Quarantine → Neo4j 5 Property Graph → Neo4j GDS 2.x Jaccard / Louvain / PageRank → 3-Stage Hybrid Top-N Cascade)**. | Multi-hop retail relationships (`Customer → Order → Product ← Order ← Peer`) are expensive in relational SQL and opaque in black-box models. A Property Graph with GDS 2.x provides native traversals, strong basket communities (`Q = 0.7050`), and auditable recommendations (collaborative Jaccard → `CO_PURCHASED` cross-sell → PageRank hub). | **Neo4j 5.26**, **Cypher**, **Neo4j GDS 2.x**, **Python 3.11**, **SQLite WAL**, **Rust (`portfolio_fast_core`, `orjson`)** | Rootless `Containerfile` + `compose.yaml` Neo4j 5 + APOC/GDS (**Docker** & **Podman**) |
| **22** | `22-graphrag-neo4j` | 🗓️ Planned | Answers multi-hop questions by combining vector semantic search with a schema-validated knowledge graph, returning verifiable source citations. | **Hybrid GraphRAG Architecture (Ingestion + Schema-Validated LLM Extraction → Neo4j Vector Index + Knowledge Graph → Hybrid Retrieval + Grounded Generation)**. | Pure vector RAG struggles with indirect multi-entity hops and lacks structural provenance. Combining vector embeddings with deterministic Neo4j graph traversals reduces hallucinations and supports exact citation-grounded evaluation. | **Neo4j 5 Vector Index**, **Cypher**, **Python**, **LLM API**, `sentence-transformers` | `Containerfile` + `compose.yaml` Neo4j 5 (**Docker** & **Podman**) |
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
  - **Verified Results:** **`19 passed` (`pytest -W error`, 0 warnings)**, **`10/10` static checks**, **`4` Louvain communities (`Q = 0.7050`)**, **100% Top-5 coverage** (`600` recommendations in `278.8 ms` across `1,200` orders / `120` customers).
- **Primary CLI:** `retail-graph` (`--validate-graph`, `--orders 1200`, `--recommend CUST-0001`, `--top-k 5`, `--mode memory|neo4j`, `--json-summary`).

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
