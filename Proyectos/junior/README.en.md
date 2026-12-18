# Junior Projects — Data Engineering Portfolio (`01`–`05`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **5 foundational (Junior-level)** Data Engineering projects built to production standards: modular architecture, verified idempotency, data quality & governance, **OWASP Top 10 / CWE** security controls, automated test suites (`pytest -W error`), and **100% reproducibility on both Docker and Podman** using rootless OCI `Containerfile` definitions (`USER appuser`, UID `10001`) and hardened Compose files.

---

## Architectural Overview of the 5 Projects

```mermaid
flowchart TB
    P1["01. Retail ETL<br/>Classic Batch ETL + Quarantine + UPSERT"]
    P2["02. GCP Data Lake<br/>Multi-Zone Data Lake Raw/Processed + BigQuery ELT"]
    P3["03. Azure Data Factory<br/>Cloud-Native Orchestrated Integration (ADF + ADLS Gen2 + Azure SQL)"]
    P4["04. Retail Data Warehouse<br/>Kimball Star Schema + Incremental Watermark + BI"]
    P5["05. Multi-API Ingestion<br/>Fan-In / Adapter Hub + Bulkhead + Anti-SSRF Gateway"]

    P1 --> P2 --> P3 --> P4 --> P5
```

---

## Comparison Matrix: What Each Project Does, Architecture Used, and Why

| # | Project | What It Does | Architecture Used | Why This Architecture Was Chosen | Container / Local Orchestration |
| :-: | :--- | :--- | :--- | :--- | :--- |
| **01** | [01-retail-etl](01-retail-etl/README.en.md) | Ingests one or more retail sales CSV files, validates schema and types, routes malformed rows to quarantine, and loads clean records into PostgreSQL with run auditing. | **Classic Layered Batch ETL** (`Extract → Transform & Quality → Load`) + **Dead-Letter / Quarantine** + **Idempotent UPSERT**. | Best fit for periodic tabular batch loads requiring strict pre-load quality validation before writing to a relational database, ensuring duplicate-free re-runs (`ON CONFLICT DO UPDATE`) and execution traceability (`retail.etl_runs`). | `Containerfile` + `docker-compose.yml` (**Docker** & **Podman**) |
| **02** | [02-gcp-data-lake](02-gcp-data-lake/README.en.md) | Lands raw CSV/JSON files into `raw/`, validates and converts them into Hive-partitioned **Snappy Parquet** in `processed/`, and exposes them in **BigQuery** (external + native tables). | **Multi-Zone Data Lake (`Raw / Processed`) + Lake-to-Warehouse (Serverless GCP ELT)**. | Decouples low-cost immutable Object Storage (GCS) from serverless analytical compute (BigQuery), lowering scan costs via Hive partitioning (`category/order_year/order_month`) while preserving original raw files. | `Containerfile` (**Docker** & **Podman**) + zero-cost local mode |
| **03** | [03-azure-data-factory](03-azure-data-factory/README.en.md) | Parameterized **Azure Data Factory (ADF)** pipeline moving CSV files from landing to **ADLS Gen2**, validating quality, and consolidating via `MERGE` into **Azure SQL Database**. | **Cloud-Native Orchestrated Integration (Parameterized ELT: Landing → ADLS Gen2 Raw → SQL Staging → MERGE Curated)**. | Separates declarative data movement (ADF JSON pipelines/datasets) from hierarchical lake storage and transactional consolidation (`usp_merge_sales_from_staging`), enabling deterministic `processingDate` backfills with zero embedded credentials. | `Containerfile` + `docker-compose.yml` with Azurite (**Docker** & **Podman**) |
| **04** | [04-retail-data-warehouse](04-retail-data-warehouse/README.en.md) | Builds a retail analytical Data Warehouse with 4 dimensions, a sales fact table, surrogate keys (`*_sk`), watermark-based incremental loads, PII hashing, and Power BI-ready views. | **Dimensional Data Warehouse — Kimball Star Schema** + **Incremental Watermark** + **BI Semantic Layer**. | Optimizes OLAP analytics (aggregations and single-hop joins between facts and dimensions) over normalized 3NF operational schemas, maintaining referential integrity while avoiding full historical reloads on every run. | `Containerfile` + `docker-compose.yml` with PostgreSQL 16 (**Docker** & **Podman**) |
| **05** | [05-multi-api-ingestion](05-multi-api-ingestion/README.en.md) | Consumes 3 heterogeneous REST APIs (Open-Meteo weather, Frankfurter FX rates, DummyJSON paginated catalog), normalizes into `UnifiedRecord`, and persists to SQLite, PostgreSQL, or BigQuery. | **Decoupled Multi-Source Ingestion Hub (Fan-In / Adapter)** + **Bulkhead Fault Isolation** + **Anti-SSRF HTTP Gateway**. | Integrates REST APIs with incompatible schemas and pagination models without tight coupling between connectors, ensuring that an outage or timeout on one external API never blocks ingestion or persistence of the others. | `Containerfile` + `docker-compose.yml` with PostgreSQL 16 (**Docker** & **Podman**) |

---

## Project Breakdown

### 01. Retail Sales ETL Pipeline ([EN](01-retail-etl/README.en.md) | [ES](01-retail-etl/README.md))
- **Goal:** Process retail sales CSV batches with data cleaning, net revenue calculation, `transaction_id` deduplication, traceable invalid-row quarantine (`rejection_reason`), and idempotent PostgreSQL loading.
- **Architecture & Rationale:** **Modular Classic Batch ETL** (`extract.py`, `transform.py`, `load.py`, `pipeline.py`). Splitting extraction, validation, and loading simplifies unit testing, protects the target database from corrupted rows, and guarantees safe re-runs via `UPSERT`.

### 02. Basic Data Lake on GCP ([EN](02-gcp-data-lake/README.en.md) | [ES](02-gcp-data-lake/README.md))
- **Goal:** Build a reproducible Google Cloud Platform Data Lake (immutable `raw/` + PyArrow Hive-partitioned Parquet `processed/` + external and native BigQuery tables) with an equivalent local filesystem backend (`STORAGE_MODE=local`) for zero-cost testing.
- **Architecture & Rationale:** **Multi-Zone Data Lake + Serverless ELT**. The `raw → processed` split ensures full replayability if transformation rules evolve, while columnar Parquet with Hive partitions minimizes bytes scanned and BigQuery query costs.

### 03. Azure Data Factory Integration ([EN](03-azure-data-factory/README.en.md) | [ES](03-azure-data-factory/README.md))
- **Goal:** Orchestrate parameterized sales ingestion using authentic **Azure Data Factory** artifacts (Managed Identity Linked Services, Datasets, Pipeline, Schedule Trigger), **ADLS Gen2** storage, and transactional **Azure SQL** `MERGE`.
- **Architecture & Rationale:** **Cloud-Native Parameterized Orchestrated ELT**. Externalizing paths and dates (`processingDate`) into declarative JSON artifacts with Managed Identity + Key Vault authentication makes the pipeline auditable, repeatable, and secret-free.

### 04. Retail Data Warehouse — Star Schema ([EN](04-retail-data-warehouse/README.en.md) | [ES](04-retail-data-warehouse/README.md))
- **Goal:** Implement an analytical Star Schema (`dim_date`, `dim_product`, `dim_customer`, `dim_store`, `fact_sales`, `etl_watermarks`) with margin analytics, `SHA-256` email pseudonymization, and BI views (`vw_sales_bi`).
- **Architecture & Rationale:** **Kimball Star Schema with Watermark Incremental Loads**. Dimensional modeling reduces query complexity and speeds up BI dashboards, while watermark tracking enables efficient, idempotent incremental loads.

### 05. Multi-API REST Ingestion Hub ([EN](05-multi-api-ingestion/README.en.md) | [ES](05-multi-api-ingestion/README.md))
- **Goal:** Ingest 3 distinct external REST APIs into a single canonical contract (`UnifiedRecord`), featuring a reproducible offline demo mode, rate limiting, `Retry-After` compliance, and exponential backoff.
- **Architecture & Rationale:** **Fan-In / Adapter Hub with Bulkhead & Resilient HTTP Gateway**. Each connector independently maps its source payload into the canonical contract, while a shared HTTP gateway enforces SSRF protection, payload caps, and retry policies without duplicating networking code.

---

## Reproducibility with Docker and Podman

All Junior projects include an **OCI-compliant `Containerfile`** (compatible without modification in both **Docker** and **Podman**) running as a **non-root user (`appuser`, UID `10001`)**. Projects with companion services (`01`, `03`, `04`, `05`) also include hardened `docker-compose.yml` definitions bound exclusively to `127.0.0.1` with `no-new-privileges:true`.

### Equivalent Commands (Docker vs Podman)

From any of the 5 project folders (`01-retail-etl` through `05-multi-api-ingestion`):

```bash
# 1. Create local environment file (never commit .env)
cp .env.example .env

# 2. Build OCI container image (works identically in Docker and Podman)
docker build -t <project-name>:latest -f Containerfile .
# or with Podman:
podman build -t <project-name>:latest -f Containerfile .

# 3. Start local services (PostgreSQL / Azurite in projects 01, 03, 04, 05)
docker compose up -d
# or with Podman:
podman compose up -d
```

### Quick Container Run Examples

| Project | Docker Command | Podman Command |
| :--- | :--- | :--- |
| **01-retail-etl** | `docker run --rm --env-file .env retail-etl:latest --help` | `podman run --rm --env-file .env retail-etl:latest --help` |
| **02-gcp-data-lake** | `docker run --rm --env-file .env gcp-datalake:latest` | `podman run --rm --env-file .env gcp-datalake:latest` |
| **03-azure-data-factory** | `docker run --rm --env-file .env adf-pipeline:latest --validate-adf` | `podman run --rm --env-file .env adf-pipeline:latest --validate-adf` |
| **04-retail-data-warehouse** | `docker run --rm --env-file .env retail-dw:latest --show-kpis` | `podman run --rm --env-file .env retail-dw:latest --show-kpis` |
| **05-multi-api-ingestion** | `docker run --rm --env-file .env multi-api-ingest:latest --offline-demo --json-summary` | `podman run --rm --env-file .env multi-api-ingest:latest --offline-demo --json-summary` |

---

## Verified Data Governance & Security Controls

Before publishing, all 5 projects passed end-to-end verification across:

- **Data quality & governance:** pre-Pandas duplicate CSV header rejection (exact and case-insensitive), strict schema and type validation, traceable quarantine exports (`rejection_reason`), verified idempotency (`ON CONFLICT` / `MERGE`), run audit tables, and `SHA-256` PII pseudonymization (`04`).
- **OWASP Top 10 / CWE security:**
  - `A01 / CWE-22`: path containment (`is_relative_to`) preventing Path Traversal and least-privilege IAM in GCP/Azure scripts.
  - `A02 / CWE-798 / CWE-319`: zero hardcoded secrets across code, YAML, SQL, and JSON; enforced TLS (`sslmode`, `verify=True`, `encrypt="mandatory"`).
  - `A03 / CWE-89 / CWE-78 / CWE-1236`: 100% parameterized SQL, PowerShell `[ValidatePattern]` parameter validation, and CSV Formula Injection neutralization in quarantine exports.
  - `A04 / CWE-400 / CWE-674`: file size and HTTP payload caps plus JSON nesting bomb (`RecursionError`) protection.
  - `A05 / CWE-250`: rootless containers (`USER appuser`) and `127.0.0.1`-bound Compose services with `no-new-privileges:true`.
  - `A10 / CWE-918`: HTTPS allowlist anti-SSRF blocking private IPs, loopback, cloud metadata endpoints, and HTTP redirects (`05`).
- **Code quality & testing:** clean Python, JSON, YAML, TOML, and PowerShell AST validation; strict `pytest -W error` passing across all 5 projects (**102 passed, 0 failed, 0 warnings**).

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
