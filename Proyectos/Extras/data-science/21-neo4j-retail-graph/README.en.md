# 21. Neo4j Retail Graph Analytics (Cypher + GDS Jaccard, Louvain & PageRank)

> **Idioma / Language:** [Español](README.md) | **English**

Graph & Graph Data Science specialization project (`projects/extras/data-science/`) that models retail transactions in a **Neo4j 5 Property Graph** using idempotent `MERGE` ingestion, **Louvain** community detection over co-purchase affinity (`CO_PURCHASED`), **Jaccard** collaborative similarity (`SIMILAR_TO`), weighted **PageRank** centrality for cross-sell hubs, and explainable **Top-N** product recommendations.

Includes a **zero-cost deterministic local graph engine (`GRAPH_MODE=memory`)** with full algorithmic parity, a **production Neo4j 5 + GDS adapter (`GRAPH_MODE=neo4j`)** with zero silent fallback to memory, strict **ISO-4217 currency allowlist (`VALID_CURRENCIES`)** and upfront generator validation (`num_customers >= 1`), optional **Rust** acceleration (`portfolio_fast_core` / `orjson`), **OWASP Top 10 / CWE-943 / CWE-1236 / PII SHA-256** security controls, and **Docker & Podman** reproducibility.

---

## Architecture Pattern

Dual-Engine **Graph Analytics Pipeline (`memory` / `neo4j`) structured with explicit Trust Boundaries, PII-Redacted Quarantine, Neo4j 5 + GDS 2.x, Explainable 3-Stage Hybrid Cascade, and WORM Audit**:

```mermaid
flowchart LR
    subgraph TB1["Trust Boundary 1 · Untrusted Input & ETL"]
        GEN["Retail Generator / Feed (data_generator.py)<br/>Validates num_customers >= 1 · total_orders [20..250k]"]
        ETL["Validation & Cleaning (graph_engine.py)<br/>ISO-4217 VALID_CURRENCIES · SAFE_*_RE (CWE-943)<br/>SHA-256 PII · Dedup (order_id, product_id) · Header Consistency"]
        Q["Deduplicated Quarantine (CWE-1236)<br/>data/quarantine/retail_graph_quarantine.csv<br/>([REDACTED_EMAIL] · [REDACTED_PAN] · [REDACTED_PHONE] · [REDACTED_SECRET])"]
        GEN --> ETL
        ETL -- "USDX / CWE-943 / qty<=0 / formula" --> Q
    end

    subgraph TB2["Trust Boundary 2 · Graph Engine & GDS Algorithms"]
        MEM["InMemoryRetailGraph (GRAPH_MODE=memory)<br/>MERGE · CO_PURCHASED · Bitmask Jaccard<br/>Louvain Q · Weighted PageRank"]
        N4J["Neo4jGraphAdapter (GRAPH_MODE=neo4j)<br/>Bolt/TLS · UNWIND $rows MERGE · $run_token<br/>GDS 2.x (or Pure-Cypher Jaccard Fallback)"]
        ETL --> MEM
        ETL -- "neo4j mode only (fail-fast)" --> N4J
    end

    subgraph TB3["Trust Boundary 3 · Graph Storage & WORM Audit"]
        PG["Neo4j 5.26 Property Graph<br/>:Customer · :Order · :Product · :Category · :Store<br/>:PLACED · :AT_STORE · :CONTAINS · :IN_CATEGORY · :CO_PURCHASED · :SIMILAR_TO"]
        WORM["WORM Ledger (data/warehouse/graph_audit.db)<br/>graph_pipeline_runs (SQLite WAL)<br/>Triggers BEFORE UPDATE / DELETE -> ABORT"]
        N4J --> PG
        MEM --> WORM
        N4J --> WORM
    end

    subgraph TB4["Trust Boundary 4 · Top-N Recommendations, Exports & Cloud"]
        REC["Explainable 3-Stage Hybrid Cascade<br/>1) collaborative_jaccard -> 2) copurchase_cross_sell<br/>-> 3) pagerank_popular_hub (Cold-Start)"]
        OUT["Sanitized Exports (CWE-1236) & JSON<br/>recommendations.csv · product_communities.csv<br/>copurchase_pairs.csv · graph_metrics.json"]
        CLD["Cloud Serving & Rootless OCI<br/>Neo4j AuraDB (neo4j+s://) · ECS / Cloud Run / ACA<br/>compose.yaml (127.0.0.1) · Containerfile (USER appuser)"]
        MEM --> REC
        PG --> REC
        REC --> OUT
        OUT --> CLD
    end
```

### Component Responsibility Table

| Component / Artifact | Layer | Exact Technical Responsibility |
| :--- | :--- | :--- |
| `src/retail_graph/config.py` | Configuration (CWE-20 / CWE-943) | Immutable `RetailGraphConfig` validating `GRAPH_MODE`, `NEO4J_URI` (`bolt`/`neo4j` + TLS), `NEO4J_DATABASE`, `NEO4J_USER`, and bounds for `default_orders_count`, `min_jaccard_similarity`, `top_k_recommendations`, `min_copurchase_support`, `louvain_resolution`, `pagerank_damping`, and `max_input_rows`. |
| `src/retail_graph/data_generator.py` | Deterministic Generator | `generate_retail_order_lines()` enforces upfront validation for `num_customers >= 1` (rejecting `bool`/non-int), `total_orders` in `[20, 250000]`, and non-empty catalog; produces 4 affinity clusters (`coffee_bakery`, `tech_office`, `fitness_nutrition`, `gourmet_wine`) with 12% cross-cluster bridges, controlled duplicates, and malformed rows. |
| `src/retail_graph/graph_engine.py` | ETL + Local Graph Engine | `validate_and_clean_order_lines()` enforces the full ISO-4217 allowlist `VALID_CURRENCIES` (`USD`, `EUR`, `GBP`, `ARS`, `MXN`, `BRL`, `CLP`, `COP` — rejecting `"USDX"` without silent truncation), `SAFE_*_RE` regexes, formula-prefix rejection, per-`order_id` header consistency, and deduplication; `InMemoryRetailGraph` runs idempotent `MERGE`, `CO_PURCHASED` (support/confidence/lift), bitmask `bit_count()` Jaccard, Louvain modularity $Q$, weighted PageRank, and 3-stage Top-N recommendations. |
| `src/retail_graph/neo4j_adapter.py` | Live Neo4j 5 + GDS Adapter | `Neo4jGraphAdapter` manages Bolt/TLS connectivity with explicit fail-fast when the `neo4j` package, credentials, or server are unavailable; batches `UNWIND $rows MERGE` (size 500) inside `execute_write()`, rebuilds `CO_PURCHASED` in two phases using `$run_token`, executes GDS 2.x (with pure-Cypher Jaccard fallback when GDS is absent), and queries live 3-stage recommendations. |
| `src/retail_graph/pipeline.py` | Orchestrator & CLI | `retail-graph` CLI entrypoint orchestrating ETL -> quarantine -> graph (`memory`/`neo4j`) -> sanitized CSVs (`recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`) -> `graph_metrics.json` -> immutable WORM audit in `graph_audit.db`, plus `--validate-graph` and `--json-summary`. |
| `src/retail_graph/security.py` | OWASP & PII Controls | `hash_pii_email()` (SHA-256 with optional Rust `portfolio_fast_core`), `redact_pii_for_quarantine()` (emails, phones, Luhn PANs, secret tokens), `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236 preserving pure negatives), `validate_cypher_identifier()` (CWE-943), `safe_subpath()` (CWE-22), and `rust_acceleration_status()`. |
| `src/retail_graph/validator.py` | Static Auditing | `validate_graph_artifacts()` runs 10 checks covering `cypher/*.cypher`, `compose.yaml` (OWASP A05), `Containerfile` (`USER appuser`), `scripts/*.ps1` (`ValidatePattern`), `docs/GRAPH_DATA_MODEL.md`, Python AST, and zero hardcoded secrets / real PII emails. |
| `src/retail_graph/logger.py` | Observability | Structured `ISO-8601 UTC` (`time.gmtime`) logging controlled via `LOG_LEVEL`. |
| `cypher/01_constraints_and_indexes.cypher` | Neo4j 5 Schema | `UNIQUE` constraints on `Customer`, `Order`, `Product`, `Category`, `Store` plus lookup indexes on `order_ts`, `louvain_community`, and `segment` (also bundled in `src/retail_graph/resources/`). |
| `cypher/02_load_retail_graph.cypher` | Cypher Ingestion | Parameterized `UNWIND $rows AS row MERGE` (zero string concatenation) and two-phase `CO_PURCHASED` materialization with `$min_support` and `$run_token` pruning. |
| `cypher/03_gds_similarity_louvain.cypher` | Neo4j GDS 2.x | Modern `gds.graph.project()`, `gds.nodeSimilarity.write` (Jaccard), `gds.louvain.write`, `gds.pageRank.write`, and stale `SIMILAR_TO` cleanup. |
| `cypher/04_recommendations_and_bi.cypher` | Serving & BI Cypher | Parameterized 3-stage hybrid queries (`$customer_id`, `$top_k`, `$exclude_product_ids`, `$remaining_k`) plus community and cross-sell BI summaries. |
| `compose.yaml`, `Containerfile`, `scripts/deploy_graph.ps1` | Runtime & Ops | Hardened Neo4j `5.26.0-community` + APOC/GDS bound to `127.0.0.1` (`cap_drop: ALL`, `no-new-privileges:true`, `${NEO4J_AUTH:?}`); rootless OCI Python image (`USER appuser`); PowerShell deploy script with `[ValidatePattern]` anti-CWE-78. |

### Architecture Decision Records (ADRs) & Trade-offs

| ADR | Decision | Rejected Alternative | Rationale & Trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · Dual Engine (`memory` / `neo4j`) with Zero Silent Fallback** | Provide full algorithmic parity in `InMemoryRetailGraph` for zero-cost dev/CI and fail fast (`RuntimeError`) whenever `GRAPH_MODE=neo4j` lacks the driver, credentials, or connectivity; inside live Neo4j, fall back to pure Cypher Jaccard only if GDS procedures are unavailable. | Silently drop back to memory mode when Neo4j fails, or require a live Neo4j cluster for every unit test. | Prevents false-green production runs on misconfigured deployments while keeping local testing fast and deterministic; pure-Cypher fallback reports `community_count=0`/`modularity=0.0` when GDS is absent. |
| **ADR-02 · Full ISO-4217 Currency Allowlist (`VALID_CURRENCIES`) & Upfront Generator Validation** | Validate currencies strictly against `VALID_CURRENCIES` (`USD`, `EUR`, `GBP`, `ARS`, `MXN`, `BRL`, `CLP`, `COP`) quarantining invalid values like `"USDX"` without truncation, and enforce `num_customers >= 1` and `total_orders` bounds upfront in `generate_retail_order_lines()`. | Silently slice `currency[:3]` (turning `"USDX"` into `"USD"`) or let invalid generator args fail deep inside random sampling. | Protects financial/domain integrity at the ingestion boundary; onboarding new currencies requires an explicit allowlist update. |
| **ADR-03 · Explainable 3-Stage Hybrid Cascade (100% Coverage)** | Recommend sequentially via (1) normalized `collaborative_jaccard`, (2) basket `copurchase_cross_sell`, and (3) `pagerank_popular_hub` for cold-start users, always excluding already-purchased items. | Pure Jaccard collaborative filtering (returns empty lists for new or isolated customers). | Guarantees Top-K coverage for every user with auditable `recommendation_reason` tags; scores reflect stage-specific scales (peer-normalized vs co-purchase weight vs PageRank centrality). |
| **ADR-04 · Parameterized `UNWIND MERGE` + Two-Phase `$run_token` Pruning + WORM Audit** | Load in 500-row batches inside `execute_write()`, stamp `CO_PURCHASED`/`SIMILAR_TO` with a UUID `$run_token` before pruning stale edges, and log every run in `graph_pipeline_runs` protected by `BEFORE UPDATE/DELETE -> ABORT` triggers. | Wipe the entire graph before loading, concatenate Cypher strings, or store run history in a mutable table. | Avoids empty-graph read windows, eliminates CWE-943 Cypher Injection, and preserves tamper-evident run auditability. |

---

## Pipeline Outputs & Possible Scenarios

### 1. Generated Artifacts Catalog

| Artifact / Resource | Path / Object | Format | Key Columns / Properties | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Top-N Recommendations** | `data/exports/recommendations.csv` | UTF-8 CSV (CWE-1236) | `customer_id`, `product_id`, `product_name`, `category`, `recommendation_score`, `supporting_peers`, `community_id`, `pagerank_score`, `recommendation_reason` | Explainable Top-K recommendations across all customers in the graph. |
| **Communities & PageRank** | `data/exports/product_communities.csv` | UTF-8 CSV (CWE-1236) | `product_id`, `product_name`, `category`, `unit_price_usd`, `louvain_community`, `pagerank_score` | Louvain community assignment and weighted PageRank centrality per product. |
| **Co-Purchase Pairs** | `data/exports/copurchase_pairs.csv` | UTF-8 CSV (CWE-1236) | `product_a`, `product_b`, `weight`, `support_pct`, `confidence_a_to_b`, `lift` | Basket affinity rules meeting `weight >= min_copurchase_support`. |
| **Persisted JSON Summary** | `data/exports/graph_metrics.json` | UTF-8 JSON | Full `GraphPipelineReport` payload | Standalone machine-readable metrics, top PageRank hubs, and sample recommendations. |
| **Deduplicated Quarantine** | `data/quarantine/retail_graph_quarantine.csv` | UTF-8 CSV (CWE-1236) | `order_id`, `error_reason`, `redacted_payload` | Rejected rows with PII/PAN/phone/secret scrubbing (file is removed when `quarantined_rows == 0`). |
| **SQLite WORM Audit** | `data/warehouse/graph_audit.db` -> `graph_pipeline_runs` | SQLite 3 (WAL + WORM) | `run_id`, `started_utc`, `graph_mode`, `raw_rows`, `valid_lines`, `duplicates_skipped`, `quarantined_rows`, `customers_count`, `orders_count`, `products_count`, `copurchase_edges`, `similarity_edges`, `communities_count`, `modularity_q`, `recommendations_exported`, `elapsed_ms` | Append-only immutable ledger protected by `trg_graph_pipeline_runs_immutable_update` and `trg_graph_pipeline_runs_immutable_delete`. |
| **Neo4j 5 Property Graph** *(in `--mode neo4j`)* | Database `NEO4J_DATABASE` (default `neo4j`) | Neo4j 5.26 + GDS 2.x | Nodes `:Customer`, `:Order`, `:Product`, `:Category`, `:Store`; relationships `:PLACED`, `:AT_STORE`, `:IN_CATEGORY`, `:CONTAINS`, `:CO_PURCHASED`, `:SIMILAR_TO`; properties `louvain_community`, `pagerank_score` | Live transactional & analytical graph with `UNIQUE` constraints and indexes. |

### 2. Real `--json-summary` Payload Structure

Exact payload produced by `retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary` (`GraphPipelineReport`, identical to `data/exports/graph_metrics.json`):

```json
{
  "run_id": "1a0567ec-6537-4b21-bb33-b5a5a55e09bf",
  "graph_mode": "memory",
  "raw_rows": 3410,
  "valid_lines": 3346,
  "duplicates_skipped": 37,
  "quarantined_rows": 27,
  "graph_counts": {
    "customers": 120,
    "orders": 1200,
    "products": 24,
    "categories": 12,
    "stores": 4,
    "contains_edges": 3346,
    "copurchase_edges": 120,
    "similarity_edges": 600
  },
  "communities_count": 4,
  "modularity_q": 0.705,
  "top_pagerank_products": [
    {
      "product_id": "PRD-401",
      "product_name": "Malbec Reserva Mendoza",
      "category": "Wine",
      "community_id": 3,
      "pagerank_score": 0.0451
    },
    {
      "product_id": "PRD-105",
      "product_name": "Paper V60 Filters 100pk",
      "category": "Coffee",
      "community_id": 0,
      "pagerank_score": 0.0451
    }
  ],
  "recommendations_exported": 600,
  "sample_recommendations": [
    {
      "customer_id": "CUST-0001",
      "product_id": "PRD-103",
      "product_name": "Artisan Butter Croissant",
      "category": "Bakery",
      "recommendation_score": 1.0,
      "supporting_peers": 10,
      "community_id": 0,
      "pagerank_score": 0.0416,
      "recommendation_reason": "collaborative_jaccard"
    },
    {
      "customer_id": "CUST-0001",
      "product_id": "PRD-203",
      "product_name": "USB-C 8-in-1 Docking Hub",
      "category": "Accessories",
      "recommendation_score": 0.8667,
      "supporting_peers": 3,
      "community_id": 1,
      "pagerank_score": 0.0418,
      "recommendation_reason": "copurchase_cross_sell"
    }
  ],
  "elapsed_ms": 389.07,
  "rust_acceleration": {
    "orjson": true,
    "portfolio_fast_core": true
  }
}
```

> With `--validate-graph --json-summary`, the CLI outputs `GraphValidationReport`: `{"passed": true, "checks_passed": [...], "errors": []}`.

| Field / KPI | Operational Meaning |
| :--- | :--- |
| `raw_rows` / `valid_lines` / `duplicates_skipped` / `quarantined_rows` | Exact ingestion conservation: `raw_rows == valid_lines + duplicates_skipped + quarantined_rows`. |
| `graph_counts` | Verified node counts (`customers`, `orders`, `products`, `categories`, `stores`) and edge counts (`contains_edges`, `copurchase_edges`, `similarity_edges`). |
| `communities_count` & `modularity_q` | Louvain community count and partition modularity $Q \in [-0.5, 1.0]$ (`> 0.4` indicates strong cluster separation; `~0.705` on the synthetic benchmark). |
| `sample_recommendations[].recommendation_reason` | Auditable explanation per recommendation: `collaborative_jaccard`, `copurchase_cross_sell`, or `pagerank_popular_hub`. |
| `rust_acceleration` | Indicates whether `orjson` and `portfolio_fast_core` (Rust) are active at runtime. |

### 3. Possible Scenarios, States & Exit Codes

| Scenario | Trigger / Condition | Observable State / Outcome | Exit Code / Exception |
| :--- | :--- | :--- | :--- |
| **Normal run in `memory` mode** | `retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary`. | Builds deterministic local graph (4 communities, `Q ~ 0.705`), exports 3 CSVs + `graph_metrics.json`, redacted quarantine, and WORM row in `graph_audit.db`. | `exit 0` |
| **Idempotent rerun (`MERGE`)** | Re-ingesting identical order lines in `InMemoryRetailGraph` or Neo4j 5. | `MERGE` and `(order_id, product_id)` deduplication preserve exact node/edge counts; each run appends a distinct `run_id` row to `graph_pipeline_runs`. | `exit 0` |
| **Live Neo4j 5 + GDS (`--mode neo4j`)** | Reachable Neo4j 5.26 Bolt/TLS instance with valid credentials and GDS plugin loaded. | Applies constraints, batches 500-row `execute_write` loads, runs `gds.nodeSimilarity`/`louvain`/`pageRank` (`engine="neo4j_gds"`), and serves live recommendations from Neo4j. | `exit 0` |
| **Neo4j 5 without GDS (pure-Cypher fallback)** | Reachable Neo4j/AuraDB instance without `gds.*` procedures installed. | `Neo4jGraphAdapter.run_gds_algorithms()` logs a warning and runs pure-Cypher Jaccard `SIMILAR_TO` with `$run_token` pruning (`engine="neo4j_cypher_fallback"`), keeping hybrid recommendations operational. | `exit 0` |
| **Static validation (`--validate-graph`)** | Audits 10 checks (Cypher, GDS, OWASP A05 Compose, Containerfile, PS1, docs, AST, zero secrets/PII). | `passed = true` with 10 checks; if any fails, logs each error via `logger.error`. | `exit 0` if `passed`, `exit 1` if failed |
| **Quarantine for invalid currency (`"USDX"`), injection, or formulas** | Row with `currency="USDX"` (not in `VALID_CURRENCIES`), `quantity <= 0`, malicious `customer_id` (CWE-943), `=CMD` / `+SUM` formula prefix (CWE-1236), invalid `order_ts`, or inconsistent order header for the same `order_id`. | Rejected and deduplicated into `retail_graph_quarantine.csv` with scrubbed `redacted_payload` (`[REDACTED_EMAIL]`, `[REDACTED_PAN]`, `[REDACTED_PHONE]`, `[REDACTED_SECRET]`). File is removed if 0 rows are quarantined. | `exit 0` (`quarantined_rows >= 1`) |
| **Cold-start vs returning customer** | `--recommend CUST-9999` (unknown customer) or user with fewer than `top_k` Jaccard candidates. | Cascade automatically fills remaining slots via `copurchase_cross_sell` and `pagerank_popular_hub`, always excluding already-purchased products. | `exit 0` |
| **Invalid generator or CLI bounds** | `num_customers < 1` or `bool`, `total_orders` outside `[20, 250000]`, `top_k` outside `[1, 50]`, `len(raw_rows) > max_input_rows`, or unsafe `--recommend` ID (CWE-943). | `main()` catches `ValueError`, logs structured error, and aborts cleanly without partial outputs. | `exit 1` (`ValueError`) |
| **Fail-fast in `--mode neo4j`** | Missing `pip install -e .[neo4j]`, missing `NEO4J_USER`/`NEO4J_PASSWORD`, or Bolt auth/connection failure. | Aborts explicitly with `RuntimeError` — zero silent fallback to memory. | `exit 1` (`RuntimeError`) |
| **Path Traversal (CWE-22) or WORM tamper** | Unsafe path segment in `safe_subpath()` or `UPDATE`/`DELETE` on `graph_pipeline_runs`. | Blocked immediately by path containment or SQLite WORM triggers (`ABORT`). | `exit 1` (`ValueError` / `sqlite3.IntegrityError`) |
| **Invalid CLI flags** | Unknown argument or `--mode` outside `{memory, neo4j}`. | `argparse` usage error printed to `stderr`. | `exit 2` |

### 4. Stream Separation (`stdout` vs `stderr`)

- **`stdout`:** In the current implementation (`src/retail_graph/logger.py`), `get_logger()` attaches `logging.StreamHandler(sys.stdout)`, so structured `ISO-8601 UTC` logs share `stdout` with `--json-summary` (and `logger.error(...)` is emitted when `main()` catches exceptions and returns `exit 1`).
- **`stderr`:** Receives CLI argument parsing errors emitted by `argparse` (`exit 2`).
- **Clean JSON consumption:** For automated pipelines or `jq` consumers, read the standalone pure-JSON file **`data/exports/graph_metrics.json`**, or invoke the CLI with `LOG_LEVEL=CRITICAL` when piping `--json-summary` directly from `stdout`.

---

## Data Governance & Regulatory Compliance

### Privacy, Auditability & Reproducibility Controls

- **GDPR (Art. 5, 25, 32 — Pseudonymization & Minimization):** Every `customer_email` is hashed to `email_sha256` (lowercase SHA-256, optionally Rust-accelerated) before entering `InMemoryRetailGraph` or Neo4j `:Customer` nodes; neither exported CSVs nor quarantine retain cleartext emails (`[REDACTED_EMAIL]`).
- **Quarantine anti-leakage scrubbing:** `redact_pii_for_quarantine()` redacts emails, phone numbers (`[REDACTED_PHONE]`), Luhn-valid card numbers (`[REDACTED_PAN]`), and secret tokens (`[REDACTED_SECRET]`), truncating payloads to 400 characters before persisting `retail_graph_quarantine.csv`.
- **Immutable audit ledger (WORM):** `data/warehouse/graph_audit.db` runs in WAL mode with `PRAGMA wal_checkpoint(TRUNCATE)` on close and enforces immutability on `graph_pipeline_runs` via `BEFORE UPDATE` and `BEFORE DELETE -> RAISE(ABORT)` triggers.
- **Least-privilege Neo4j & containers:** Credentials are injected exclusively through environment variables (`NEO4J_AUTH`, `NEO4J_USER`, `NEO4J_PASSWORD`), Neo4j procedures are restricted to `gds.*,apoc.*`, local ports bind strictly to `127.0.0.1`, and the OCI container runs as `USER appuser` (UID `10001`).

---

## OWASP Top 10 (2021) & CWE Security Matrix

| OWASP Category (2021) | CWE(s) | Implemented Code, Cypher, Container & IaC Controls | Automated Verification |
| :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-22`, `CWE-284` | `safe_subpath()` blocks path traversal (`..`) for exports and quarantine; rootless `USER appuser` in `Containerfile`; `compose.yaml` binds Neo4j strictly to `127.0.0.1` and restricts procedures via `NEO4J_dbms_security_procedures_allowlist: "gds.*,apoc.*"`. | `test_cwe943_cypher_injection_and_cwe22_path_traversal_guards`, `validate_graph_artifacts()` |
| **A02 · Cryptographic Failures** | `CWE-327`, `CWE-319`, `CWE-798` | `hash_pii_email()` SHA-256 pseudonymization, Luhn/PII/secret scrubbing in `redact_pii_for_quarantine()`, TLS URI support (`neo4j+s://`, `bolt+s://`) in `NEO4J_URI_RE`, and static `HARDCODED_SECRET_RE` + `REAL_EMAIL_RE` checks. | `test_pii_hashed_and_never_leaked_in_exports_or_quarantine`, `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit`, `validate_graph_artifacts()` |
| **A03 · Injection** | `CWE-943`, `CWE-1236`, `CWE-78`, `CWE-20` | 100% parameterized Cypher (`UNWIND $rows`, `$customer_id`, `$top_k`, `$min_support`, `$run_token`), `validate_cypher_identifier()`, `SAFE_*_RE` + `VALID_CURRENCIES`, `sanitize_csv_value()` (preserving pure negative numbers), and `[ValidatePattern]` in `scripts/deploy_graph.ps1`. | `test_cwe943_cypher_injection_and_cwe22_path_traversal_guards`, `test_cwe1236_csv_formula_sanitization`, `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit` |
| **A04 · Insecure Design** | `CWE-400`, `CWE-755` | Bounded `max_input_rows` (`[100, 1_000_000]`), upfront `num_customers >= 1` and `total_orders [20, 250_000]` checks, fail-fast `GRAPH_MODE=neo4j` with no silent fallback, and per-`order_id` header consistency enforcement. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, domain tests in `tests/test_retail_graph.py` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | Hardened `compose.yaml` (`cap_drop: ALL`, minimal startup `cap_add` for UID 7474 drop, `no-new-privileges:true`, `127.0.0.1` bindings, `${NEO4J_AUTH:?}`) and rootless FQDN `Containerfile` (`docker.io/library/python:`). | `validate_graph_artifacts()` (`compose_neo4j5_gds_hardened_owasp_a05`, `containerfile_rootless_appuser`) |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Pinned image `docker.io/library/neo4j:5.26.0-community` (no `:latest`), modern `gds.graph.project()` (deprecated `gds.graph.project.cypher` banned), and clean `pytest -v -W error`. | `validate_graph_artifacts()` (`cypher_gds_jaccard_louvain_pagerank_present`), `pytest -v -W error` |
| **A07 · Identification & Authentication Failures** | `CWE-287`, `CWE-798` | `Neo4jGraphAdapter` requires `NEO4J_USER` and `NEO4J_PASSWORD` from environment and verifies connectivity upfront; zero embedded credentials in Git or image. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, `validate_graph_artifacts()` (`zero_hardcoded_secrets_and_pii_clean`) |
| **A08 · Software & Data Integrity Failures** | `CWE-345` | Idempotent `MERGE` loading, two-phase `$run_token` edge pruning (no global pre-wipe), and SQLite WORM triggers on `graph_pipeline_runs`. | `test_governance_anti_leakage_formula_prefix_cli_validation_and_immutable_audit`, idempotency tests in `tests/test_retail_graph.py` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-532`, `CWE-778` | Structured UTC logging (`time.gmtime`, `%Y-%m-%dT%H:%M:%SZ`) with zero email/password exposure, redacted quarantine, and persistent run telemetry in `graph_pipeline_runs`. | `test_config_validation_fail_fast_neo4j_and_utc_logger`, `test_pii_hashed_and_never_leaked_in_exports_or_quarantine` |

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

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../../rust_core/README.md) (a zero-dependency Rust `cdylib` loaded in-process via `ctypes` C-ABI) and defines the optional **`orjson`** extra (`pip install -e ".[rust]"`):

- **Accelerated modules & primitives in `src/retail_graph/`:**
  - `src/retail_graph/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_pii_email`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/retail_graph/graph_engine.py` (per-customer SHA-256 `email_sha256` pseudonymization) and `src/retail_graph/pipeline.py` (batch OWASP `CWE-1236` sanitization for `recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`, and quarantine exports).
  - `src/retail_graph/security.py` (`rust_acceleration_status()`): also probes **`orjson`** availability (installed via `pip install -e ".[rust]"`) and reports both accelerators (`{"orjson": bool, "portfolio_fast_core": bool}`).
- **Building & installing `rust_core` (optional):**
  ```powershell
  # Windows (PowerShell 5.1+, from this project root)
  Push-Location ..\..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Containers (from this project root)
  (cd ../../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../../rust_core
  ```
  *(On macOS copy `libportfolio_fast_core.dylib`. Install the `orjson` extra via `pip install -e ".[rust]"`.)*
- **Automatic pure-Python fallback & runtime verification:** When the native binary or `orjson` is absent (e.g., rootless OCI containers or CI without Cargo/Rust), execution transparently falls back to pure Python (`hashlib` + `CWE-1236` sanitization) with zero external build dependencies. Active status is reported automatically in `--json-summary` (`rust_acceleration` and `data/exports/graph_metrics.json`) and via:
  ```powershell
  python -c "from retail_graph.security import rust_acceleration_status; print(rust_acceleration_status())"
  retail-graph --orders 1200 --recommend CUST-0001 --top-k 5 --json-summary
  ```

---

## Cloud Deployment & Data Loading (Neo4j AuraDB · AWS · Azure · GCP)

The `retail-graph` pipeline supports rootless OCI deployment (`Containerfile`, `USER appuser`, UID `10001`, bundling `cypher/*.cypher` inside the wheel via `importlib.resources`) connected to **Neo4j AuraDB** (hosted on AWS, Azure, or GCP over **PrivateLink / Private Service Connect / VPC Peering**) and publishes analytical artifacts (`recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`, `graph_metrics.json`, `retail_graph_quarantine.csv`, and `graph_audit.db` snapshots) to your cloud lakehouse.

### Multi-Cloud Service Mapping Table

| Capability / Layer | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Container Registry & Runtime** | Amazon ECR + Amazon ECS Fargate (Scheduled Task) | Azure Container Registry (ACR) + Azure Container Apps Jobs | Artifact Registry + Cloud Run Jobs |
| **Managed Graph & Private Networking** | Neo4j AuraDB on AWS (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + AWS PrivateLink | Neo4j AuraDB on Azure (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + Azure Private Link | Neo4j AuraDB on GCP (`neo4j+s://<AURADB_ID>.databases.neo4j.io`) + Private Service Connect |
| **Object Storage (CSV / JSON / Audit)** | Amazon S3 (`s3://<BUCKET>/retail-graph/`) with SSE-KMS | Azure Data Lake Storage Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/retail-graph/`) | Google Cloud Storage (`gs://<BUCKET>/retail-graph/`) with CMEK |
| **Analytical Serving / BI** | AWS Glue Data Catalog + Amazon Athena (querying `recommendations.csv` / `copurchase_pairs.csv`) | Azure Synapse Analytics Serverless SQL (`OPENROWSET` over ADLS Gen2) | BigQuery (`bq load` for `recommendations.csv`, `product_communities.csv`, `copurchase_pairs.csv`) |
| **Secrets & IAM Auth** | AWS Secrets Manager (`NEO4J_PASSWORD`, `NEO4J_URI`) + IAM Task Execution Role | Azure Key Vault + User-Assigned Managed Identity | Secret Manager + Workload Identity / Service Account |
| **Orchestration / Scheduling** | Amazon EventBridge Scheduler / AWS Step Functions | Azure Container Apps Cron Trigger / Azure Data Factory | Cloud Scheduler / Cloud Workflows |

> **Neo4j AuraDB Runtime Notes:** `Neo4jGraphAdapter` enforces TLS (`neo4j+s://`) with `max_connection_lifetime=300s`, `liveness_check_timeout=60s`, and managed `execute_write()` transactions. When AuraDB does not enable AuraDS/GDS, it falls back cleanly to pure-Cypher Jaccard while keeping Top-N recommendations operational. On read-only root filesystems, set `EXPORT_DIR=/tmp/exports`, `QUARANTINE_DIR=/tmp/quarantine`, and `AUDIT_DB_PATH=/tmp/graph_audit.db`.

### AWS Integration

1. **Push the OCI image to Amazon ECR and store Neo4j AuraDB credentials in Secrets Manager:**
```bash
aws ecr create-repository --repository-name retail-graph --region <AWS_REGION>
aws ecr get-login-password --region <AWS_REGION> | podman login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com

podman build -f Containerfile -t <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/retail-graph:latest .
podman push <ACCOUNT_ID>.dkr.ecr.<AWS_REGION>.amazonaws.com/retail-graph:latest

aws secretsmanager create-secret \
  --name retail-graph/auradb-password \
  --secret-string "<AURADB_PASSWORD>" \
  --region <AWS_REGION>
```

2. **Run the pipeline on Amazon ECS Fargate (reaching AuraDB over AWS PrivateLink) with injected secrets:**
```bash
aws ecs run-task \
  --cluster <ECS_CLUSTER> \
  --launch-type FARGATE \
  --task-definition retail-graph-job:1 \
  --network-configuration "awsvpcConfiguration={subnets=[<PRIVATE_SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
  --overrides '{
    "containerOverrides": [{
      "name": "retail-graph",
      "command": ["--mode", "neo4j", "--orders", "1200", "--recommend", "CUST-0001", "--top-k", "5", "--json-summary"],
      "environment": [
        {"name": "GRAPH_MODE", "value": "neo4j"},
        {"name": "NEO4J_URI", "value": "neo4j+s://<AURADB_ID>.databases.neo4j.io"},
        {"name": "NEO4J_DATABASE", "value": "neo4j"},
        {"name": "NEO4J_USER", "value": "neo4j"},
        {"name": "EXPORT_DIR", "value": "/tmp/exports"},
        {"name": "QUARANTINE_DIR", "value": "/tmp/quarantine"},
        {"name": "AUDIT_DB_PATH", "value": "/tmp/graph_audit.db"}
      ]
    }]
  }'
```

3. **Upload exported artifacts to Amazon S3 and catalog them in AWS Glue / Athena:**
```bash
aws s3 cp data/exports/recommendations.csv s3://<BUCKET>/retail-graph/exports/recommendations/recommendations.csv --sse aws:kms
aws s3 cp data/exports/product_communities.csv s3://<BUCKET>/retail-graph/exports/communities/product_communities.csv --sse aws:kms
aws s3 cp data/exports/copurchase_pairs.csv s3://<BUCKET>/retail-graph/exports/copurchase/copurchase_pairs.csv --sse aws:kms
aws s3 cp data/exports/graph_metrics.json s3://<BUCKET>/retail-graph/metrics/graph_metrics.json --sse aws:kms
aws s3 cp data/warehouse/graph_audit.db s3://<BUCKET>/retail-graph/audit/graph_audit.db --sse aws:kms

aws glue start-crawler --name retail-graph-exports-crawler --region <AWS_REGION>
aws athena start-query-execution \
  --query-string "SELECT customer_id, product_id, recommendation_score, recommendation_reason FROM retail_graph_db.recommendations ORDER BY recommendation_score DESC LIMIT 20;" \
  --result-configuration "OutputLocation=s3://<BUCKET>/athena-results/"
```

### Microsoft Azure Integration

1. **Build the image in Azure Container Registry (ACR) and store the AuraDB password in Azure Key Vault:**
```bash
az acr build --registry <ACR_NAME> --image retail-graph:latest --file Containerfile .

az keyvault secret set \
  --vault-name <KEY_VAULT_NAME> \
  --name neo4j-auradb-password \
  --value "<AURADB_PASSWORD>"
```

2. **Create and trigger a VNet-integrated Azure Container Apps Job (Private Link to AuraDB) using Managed Identity:**
```bash
az containerapp job create \
  --name retail-graph-job \
  --resource-group <RG> \
  --environment <ACA_ENV> \
  --trigger-type Schedule \
  --cron-expression "0 2 * * *" \
  --image <ACR_NAME>.azurecr.io/retail-graph:latest \
  --registry-server <ACR_NAME>.azurecr.io \
  --mi-user-assigned <MANAGED_IDENTITY_ID> \
  --secrets "neo4j-pass=keyvaultref:https://<KEY_VAULT_NAME>.vault.azure.net/secrets/neo4j-auradb-password,identityref:<MANAGED_IDENTITY_ID>" \
  --env-vars GRAPH_MODE=neo4j NEO4J_URI=neo4j+s://<AURADB_ID>.databases.neo4j.io NEO4J_DATABASE=neo4j NEO4J_USER=neo4j NEO4J_PASSWORD=secretref:neo4j-pass EXPORT_DIR=/tmp/exports QUARANTINE_DIR=/tmp/quarantine AUDIT_DB_PATH=/tmp/graph_audit.db \
  --args "--mode" "neo4j" "--orders" "1200" "--recommend" "CUST-0001" "--top-k" "5" "--json-summary"

az containerapp job start --name retail-graph-job --resource-group <RG>
```

3. **Upload exports to ADLS Gen2 and query via Azure Synapse Analytics Serverless SQL:**
```bash
az storage fs file upload-batch \
  --account-name <STORAGE_ACCOUNT> \
  --destination <CONTAINER>/retail-graph/exports \
  --source data/exports \
  --auth-mode login

az synapse sql query \
  --workspace-name <SYNAPSE_WORKSPACE> \
  --sql "SELECT TOP 20 * FROM OPENROWSET(BULK 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/<CONTAINER>/retail-graph/exports/recommendations.csv', FORMAT='CSV', PARSER_VERSION='2.0', HEADER_ROW=TRUE) AS recs;"
```

### Google Cloud Platform (GCP) Integration

1. **Push the OCI image to Artifact Registry and create the AuraDB secret in Secret Manager:**
```bash
gcloud artifacts repositories create retail-graph \
  --repository-format=docker --location=<GCP_REGION> --project=<PROJECT_ID>

gcloud auth configure-docker <GCP_REGION>-docker.pkg.dev
podman build -f Containerfile -t <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest .
podman push <GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest

printf "%s" "<AURADB_PASSWORD>" | gcloud secrets create retail-graph-auradb-password \
  --data-file=- --replication-policy="automatic" --project=<PROJECT_ID>
```

2. **Deploy and execute a Cloud Run Job over VPC (Private Service Connect to AuraDB):**
```bash
gcloud run jobs create retail-graph-job \
  --image=<GCP_REGION>-docker.pkg.dev/<PROJECT_ID>/retail-graph/retail-graph:latest \
  --region=<GCP_REGION> \
  --service-account=<SA_NAME>@<PROJECT_ID>.iam.gserviceaccount.com \
  --vpc-connector=<VPC_CONNECTOR> \
  --set-env-vars="GRAPH_MODE=neo4j,NEO4J_URI=neo4j+s://<AURADB_ID>.databases.neo4j.io,NEO4J_DATABASE=neo4j,NEO4J_USER=neo4j,EXPORT_DIR=/tmp/exports,QUARANTINE_DIR=/tmp/quarantine,AUDIT_DB_PATH=/tmp/graph_audit.db" \
  --set-secrets="NEO4J_PASSWORD=retail-graph-auradb-password:latest" \
  --args="--mode,neo4j,--orders,1200,--recommend,CUST-0001,--top-k,5,--json-summary"

gcloud run jobs execute retail-graph-job --region=<GCP_REGION> --wait
```

3. **Upload artifacts to Google Cloud Storage (GCS) and load analytical tables into BigQuery:**
```bash
gcloud storage cp data/exports/*.csv data/exports/graph_metrics.json gs://<BUCKET>/retail-graph/exports/
gcloud storage cp data/warehouse/graph_audit.db gs://<BUCKET>/retail-graph/audit/

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.recommendations \
  gs://<BUCKET>/retail-graph/exports/recommendations.csv

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.product_communities \
  gs://<BUCKET>/retail-graph/exports/product_communities.csv

bq load --autodetect --replace --source_format=CSV --skip_leading_rows=1 \
  <PROJECT_ID>:retail_graph.copurchase_pairs \
  gs://<BUCKET>/retail-graph/exports/copurchase_pairs.csv
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
