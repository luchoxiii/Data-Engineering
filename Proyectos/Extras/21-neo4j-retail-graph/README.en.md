# 21. Neo4j Retail Graph Analytics (Cypher + GDS Jaccard, Louvain & PageRank)

> **Idioma / Language:** [Español](README.md) | **English**

Graph & Graph Data Science specialization project (`projects/extras/data-science/`) that models retail transactions in a **Neo4j 5 Property Graph** using idempotent `MERGE` ingestion, **Louvain** community detection over co-purchase affinity (`CO_PURCHASED`), **Jaccard** collaborative similarity (`SIMILAR_TO`), weighted **PageRank** centrality for cross-sell hubs, and explainable **Top-N** product recommendations.

Includes a **zero-cost deterministic local graph engine (`GRAPH_MODE=memory`)** with full algorithmic parity, a **production Neo4j 5 + GDS adapter (`GRAPH_MODE=neo4j`)**, optional **Rust** acceleration (`portfolio_fast_core`), **OWASP Top 10 / CWE-943 / CWE-1236 / PII SHA-256** security controls, and **Docker & Podman** reproducibility.

---

## Architecture Pattern

**Graph Analytics Pipeline (Idempotent ETL + Quarantine → Neo4j 5 Property Graph → Neo4j GDS Jaccard / Louvain / PageRank → Explainable Top-N Recommendations & BI)**

```text
Synthetic Retail Orders (with controlled duplicates & malformed rows)
        │
        ▼  (CWE-943/CWE-400 Validation + SHA-256 PII + Deduplication)
   ETL & Quarantine ──▶ data/quarantine/retail_graph_quarantine.csv (CWE-1236)
        │
        ▼  (Idempotent MERGE: Customer · Order · Product · Category · Store)
   Neo4j 5 Property Graph / Deterministic Local Graph Engine
        ├──▶ CO_PURCHASED Projection (Support, Confidence & Lift)
        ├──▶ Jaccard Similarity (Customer -[:SIMILAR_TO]-> Customer)
        ├──▶ Louvain Communities (Modularity Q Optimization)
        ├──▶ Weighted PageRank (Cross-Sell Anchor Hubs)
        └──▶ Explainable Top-N Recommendations + SQLite WAL Audit
```

### Why This Architecture?
- **Native Property Graph over multi-hop SQL joins:** computing collaborative similarity (`Customer → Order → Product ← Order ← Peer`) and basket affinity (`CO_PURCHASED`) in relational SQL requires costly self-joins; in Neo4j 5 traversals run in $O(\text{degree})$ and stay fully explainable.
- **3-stage hybrid cascade with 100% coverage (including cold-start):** combines collaborative **Jaccard**, basket cross-sell (**`CO_PURCHASED`**), and weighted **PageRank** hubs, returning an auditable `recommendation_reason` per item.
- **Idempotent ingestion & cloud resilience:** batched `UNWIND $rows MERGE` inside `session.execute_write()` (automatic retries across Neo4j AuraDB leader switches) plus PII-redacted quarantine.

---

## Key Deliverables

- **Production Neo4j 5 + GDS 2.x Cypher Scripts (`cypher/`):**
  - [01_constraints_and_indexes.cypher](cypher/01_constraints_and_indexes.cypher): `UNIQUE` constraints (`Customer`, `Order`, `Product`, `Category`, `Store`) and lookup indexes.
  - [02_load_retail_graph.cypher](cypher/02_load_retail_graph.cypher): batched parameterized loading (`UNWIND $rows AS row MERGE`, zero string concatenation) and `CO_PURCHASED` projection.
  - [03_gds_similarity_louvain.cypher](cypher/03_gds_similarity_louvain.cypher): GDS projections (`gds.graph.project`), `gds.nodeSimilarity.write` (Jaccard), `gds.louvain.write`, `gds.pageRank.write`, and memory cleanup.
  - [04_recommendations_and_bi.cypher](cypher/04_recommendations_and_bi.cypher): parameterized Top-N recommendations (`$customer_id`, `$top_k`, `WHERE NOT` exclusion), community summaries, and top cross-sell pairs.
- **Python Graph Engine & Neo4j 5 Adapter (`src/retail_graph/`):**
  - `graph_engine.py`: strict ETL & quarantine, `InMemoryRetailGraph` (idempotent `MERGE`, exact Jaccard, multi-pass Louvain modularity $Q$, weighted PageRank, and Top-N recommendations).
  - `neo4j_adapter.py`: real `neo4j` Bolt/TLS driver, fail-fast without driver/credentials, GDS 2.x execution with pure-Cypher fallback when GDS is unavailable.
  - `security.py`: `SHA-256` PII email hashing & `CWE-1236` CSV sanitization accelerated with `portfolio_fast_core` (Rust) + `CWE-943` and `CWE-22` guards.
- **Model & Hardened Stack:** [docs/GRAPH_DATA_MODEL.md](docs/GRAPH_DATA_MODEL.md), [compose.yaml](compose.yaml) (hardened Neo4j 5.26 + APOC + GDS on `127.0.0.1`), rootless OCI [Containerfile](Containerfile) (`USER appuser`), and [scripts/deploy_graph.ps1](scripts/deploy_graph.ps1) (`[ValidatePattern]` CWE-78).

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Audit Cypher, GDS, Neo4j 5 Compose, Containerfile, and OWASP controls (10 checks)
retail-graph --validate-graph

# 2. Run 1,200-order retail graph pipeline (Jaccard + Louvain + PageRank + Top-N)
retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary

# 3. Run functional, algorithmic, and security test suite
pytest -v -W error
```

---

## Live Neo4j 5 Deployment (Docker / Podman)

```powershell
# 1. Export strong credentials (never commit secrets) and start Neo4j 5 + APOC + GDS
$env:NEO4J_AUTH = "neo4j/YourStrongPass123!"
.\scripts\deploy_graph.ps1 -Target local-compose -ContainerCli podman

# 2. Install Neo4j Bolt driver and run against 127.0.0.1:7687
pip install -e ".[neo4j]"
$env:NEO4J_PASSWORD = "YourStrongPass123!"
retail-graph --mode neo4j --orders 1200 --recommend CUST-0001 --json-summary
```

### Rootless OCI Container & Wheel Build (Docker or Podman)
```bash
# Build self-contained wheel (bundles cypher/ scripts via importlib.resources)
python -m pip wheel --no-deps --no-build-isolation .

# Build and audit rootless OCI image (non-editable compiled install)
podman build -f Containerfile -t retail-graph:latest .
podman run --rm retail-graph:latest --validate-graph
```

---

## Multi-Cloud Integration (Neo4j AuraDB · AWS · Azure · GCP)

| Platform / Service | Recommended Configuration | Security & Integration Notes |
| :--- | :--- | :--- |
| **Neo4j AuraDB (AWS / GCP / Azure)** | `GRAPH_MODE=neo4j`, `NEO4J_URI=neo4j+s://<id>.databases.neo4j.io` | Driver uses `max_connection_lifetime=300s`, `liveness_check_timeout=60s`, and managed `execute_write()` for cloud load balancers. Falls back cleanly to pure Cypher Jaccard if AuraDS/GDS is not enabled. |
| **AWS ECS / EKS · GCP Cloud Run · Azure Container Apps** | `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, `AUDIT_DB_PATH=/tmp/audit.db` | Wheel bundles `resources/*.cypher` and `Containerfile` runs as non-root `USER appuser` (UID `10001`), compatible with read-only root filesystems. |
| **Cloud Secret Managers** | AWS Secrets Manager / Azure Key Vault / GCP Secret Manager → `NEO4J_PASSWORD` | Zero hardcoded secrets; `compose.yaml` requires `${NEO4J_AUTH:?}` and uses Neo4j 5.26 settings (`NEO4J_server_*`). |

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
