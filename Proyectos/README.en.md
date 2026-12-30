# Data Engineering Portfolio — 28 Projects

> **Idioma / Language:** [Español](readme.md) | **English** | [Français](README.fr.md) | [Português](README.pt.md)

![Data Engineering](https://img.shields.io/badge/Area-Data%20Engineering-1565C0)
![Projects](https://img.shields.io/badge/Projects-28%2F28%20(100%25%20Active)-2E7D32)
![Tests](https://img.shields.io/badge/pytest-874%20passed%20%7C%200%20warnings-2E7D32)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Rust](https://img.shields.io/badge/Rust-portfolio__fast__core%20%7C%20orjson-DEA584?logo=rust&logoColor=black)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP%20%7C%20Databricks-orange)
![Containers](https://img.shields.io/badge/OCI-Docker%20%26%20Podman-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

Comprehensive collection of **28 hands-on Data Engineering projects**, spanning **Junior through Senior levels** plus a multi-level **Extras & Industry Verticals (`16`–`28`)** section. Every project evolves from a zero-cost reproducible local runtime into a maintainable, observable, secure (**OWASP Top 10 / PCI-DSS / GDPR**), optionally **Rust-accelerated** architecture ready for **AWS, Azure, GCP, and Databricks** using **Docker / Podman** and **Terraform**.

> **Current portfolio status:** **28/28 projects implemented and verified (`01`–`28` — 100% active)** backed by **874 automated tests (`pytest -W error`: 0 failed, 0 warnings)** and **0 SAST/compliance findings**.

---

## Table of Contents

- [Portfolio Overview Map](#portfolio-overview-map)
- [Master Status of All 28 Projects](#master-status-of-all-28-projects)
- [Repository Structure](#repository-structure)
- [Technologies & Rust Acceleration](#technologies--rust-acceleration)
- [Detailed Level Guides](#detailed-level-guides)
- [Docker & Podman Reproducibility](#docker--podman-reproducibility)
- [Architecture, Quality, Security & Observability Standards](#architecture-quality-security--observability-standards)
- [Completion Criteria](#completion-criteria)
- [Official Resources](#official-resources)
- [Authorship, Supervision & License](#authorship-supervision--license)

---

## Portfolio Overview Map

```mermaid
flowchart LR
    JR["Junior Level (01–05)<br/>✅ 5/5 Implemented · 125 tests<br/>ETL · GCP Lake · ADF · DW · Multi-API"]
    SSR["Semi-Senior Level (06–10)<br/>✅ 5/5 Implemented · 138 tests<br/>Databricks · BigQuery · Spark · Kafka · DataOps"]
    SR["Senior Level (11–15)<br/>✅ 5/5 Implemented · 143 tests<br/>Multi-Cloud · Fintech · Governance · DevSecOps · E2E"]
    EX["Multi-Level Extras (16–28)<br/>✅ 13/13 Implemented · 468 tests<br/>Advanced · Snowflake · Graphs/AI/NLP · Finance/GIS/Oil&Gas/Mining"]
    RS["rust_core/ (portfolio_fast_core)<br/>🦀 Native SHA-256 · CRC32 · CWE-1236 Acceleration"]

    JR --> SSR --> SR --> EX
    RS -.-> JR
    RS -.-> SSR
    RS -.-> SR
    RS -.-> EX
```

---

## Master Status of All 28 Projects

### Junior Level (`01`–`05`) — [View Full Junior Guide](projects/junior/README.en.md) ([ES](projects/junior/README.md))

| # | Project | Status | Primary Architecture | Clouds / Engines | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **01** | [01-retail-etl](projects/junior/01-retail-etl/README.en.md) | ✅ Implemented | Layered Batch ETL + Quarantine + UPSERT | PostgreSQL, Pandas, Rust | ✅ |
| **02** | [02-gcp-data-lake](projects/junior/02-gcp-data-lake/README.en.md) | ✅ Implemented | Multi-Zone Data Lake (`raw`/`processed`) + ELT | GCP GCS, BigQuery, PyArrow | ✅ |
| **03** | [03-azure-data-factory](projects/junior/03-azure-data-factory/README.en.md) | ✅ Implemented | Parameterized Cloud-Native Orchestrated ELT | Azure Data Factory, ADLS Gen2, Azure SQL | ✅ |
| **04** | [04-retail-data-warehouse](projects/junior/04-retail-data-warehouse/README.en.md) | ✅ Implemented | Kimball Star Schema + Incremental Watermark | PostgreSQL, SQL, Power BI | ✅ |
| **05** | [05-multi-api-ingestion](projects/junior/05-multi-api-ingestion/README.en.md) | ✅ Implemented | Fan-In / Adapter Hub + Bulkhead + Anti-SSRF | REST APIs, PostgreSQL, BigQuery | ✅ |
| | **Junior Subtotal (`01`–`05`)** | **5/5 active** | **Rootless OCI Docker & Podman** | **OWASP Top 10 / 0 findings** | **125 passed** |

### Semi-Senior Level (`06`–`10`) — [View Full Semi-Senior Guide](projects/semi-senior/README.en.md) ([ES](projects/semi-senior/README.md))

| # | Project | Status | Primary Architecture | Clouds / Engines | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **06** | [06-databricks-lakehouse](projects/semi-senior/06-databricks-lakehouse/README.en.md) | ✅ Implemented | Medallion (`Bronze/Silver/Gold`) + Delta ACID + UC | Azure/AWS/GCP Databricks, Delta Lake, DAB | **19 passed** |
| **07** | [07-bigquery-warehouse](projects/semi-senior/07-bigquery-warehouse/README.en.md) | ✅ Implemented | Dimensional Modern Data Stack ELT | GCP GCS, BigQuery, dbt, Looker Studio | **21 passed** |
| **08** | [08-spark-processing](projects/semi-senior/08-spark-processing/README.en.md) | ✅ Implemented | Distributed Compute (AQE + Salting + Broadcast) | PySpark, Parquet, Polars/Rust, EMR/Databricks/Dataproc | **21 passed** |
| **09** | [09-kafka-gcp-streaming](projects/semi-senior/09-kafka-gcp-streaming/README.en.md) | ✅ Implemented | Event-Driven Kappa Streaming + DLQ + Windows | Kafka 3.8 KRaft, GCP Pub/Sub, Dataflow/Beam, BigQuery | **22 passed** |
| **10** | [10-dataops-orchestration](projects/semi-senior/10-dataops-orchestration/README.en.md) | ✅ Implemented | Declarative DataOps & Orchestration + CI/CD | Apache Airflow, dbt, PostgreSQL, Composer/MWAA, Actions | **55 passed** |
| | **Semi-Senior Subtotal (`06`–`10`)** | **5/5 active** | **Rootless OCI Docker & Podman** | **Multi-Cloud + Verified Governance** | **138 passed** |

### Senior Level (`11`–`15`) — [View Full Senior Guide](projects/senior/README.en.md) ([ES](projects/senior/README.md))

| # | Project | Status | Primary Architecture | Clouds / Engines | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **11** | [11-multicloud-lakehouse](projects/senior/11-multicloud-lakehouse/README.en.md) | ✅ Implemented | Multi-Cloud Medallion + UniForm (Delta + Iceberg v2) | AWS S3, Azure ADLS Gen2, GCP GCS, Terraform, FinOps | **30 passed** |
| **12** | [12-fintech-realtime-platform](projects/senior/12-fintech-realtime-platform/README.en.md) | ✅ Implemented | Stateful Kappa CEP + Delta Ledger + PCI-DSS Replay | Kafka KRaft, Flink 1.19, Delta Lake, BigQuery, Redshift | **39 passed** |
| **13** | [13-enterprise-data-governance](projects/senior/13-enterprise-data-governance/README.en.md) | ✅ Implemented | Governance Control Plane + Policy-as-Code + GDPR | Great Expectations, Unity Catalog, Purview, Dataplex, dbt | **26 passed** |
| **14** | [14-devsecops-iac](projects/senior/14-devsecops-iac/README.en.md) | ✅ Implemented | Multi-Env GitOps & Shift-Left DevSecOps + WORM | Terraform, Kubernetes, GitHub Actions OIDC/Trivy, AWS/Azure/GCP | **25 passed** |
| **15** | [15-enterprise-data-platform](projects/senior/15-enterprise-data-platform/README.en.md) | ✅ Implemented | Unified Enterprise Batch + Streaming Platform | Kafka KRaft, Airflow, dbt 1.11+, PyArrow Parquet, Terraform, FinOps | **23 passed** |
| | **Senior Subtotal (`11`–`15`)** | **5/5 active** | **Rootless OCI Docker & Podman** | **PCI-DSS / GDPR / RBAC / DevSecOps / Terraform** | **143 passed** |

### Multi-Level Extras & Industry Verticals (`16`–`28`) — [View Full Extras Guide](projects/extras/README.en.md) ([ES](projects/extras/README.md))

Projects `16`–`28` live inside **`projects/extras/`**, grouped by technical level and industry vertical:

| # | Subfolder in `projects/extras/` | Level / Domain | Status | Primary Stack |
| :-: | :--- | :---: | :---: | :--- |
| **16** | [advanced/16-ecommerce-data-lake](projects/extras/advanced/16-ecommerce-data-lake/README.en.md) | Advanced (Cloud) | ✅ Implemented (`35 passed`) | AWS S3, Glue, PySpark, PyArrow/Parquet, Athena |
| **17** | [advanced/17-iot-streaming](projects/extras/advanced/17-iot-streaming/README.en.md) | Advanced (Streaming) | ✅ Implemented (`28 passed`) | Amazon Kinesis, AWS Lambda, S3, SNS, Parquet |
| **18** | [advanced/18-financial-warehouse](projects/extras/advanced/18-financial-warehouse/README.en.md) | Advanced (DW) | ✅ Implemented (`28 passed`) | Amazon Redshift, S3 `COPY`, Spectrum, Decimal, SQL |
| **19** | [advanced/19-ml-feature-engineering](projects/extras/advanced/19-ml-feature-engineering/README.en.md) | Advanced (MLOps) | ✅ Implemented (`29 passed`) | AWS EMR, PySpark, SageMaker Feature Store, Parquet |
| **20** | [advanced/20-enterprise-capstone](projects/extras/advanced/20-enterprise-capstone/README.en.md) | Advanced (Capstone) | ✅ Implemented (`36 passed`) | Batch + Streaming + Lakehouse + RBAC + IaC + CI/CD |
| **21** | [data-science/21-neo4j-retail-graph](projects/extras/data-science/21-neo4j-retail-graph/README.en.md) | Specialization (Graphs) | ✅ Implemented (`25 passed`) | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](projects/extras/data-science/22-graphrag-neo4j/README.en.md) | Specialization (AI/Graphs) | ✅ Implemented (`27 passed`) | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | [snowflake/23-snowflake-elt](projects/extras/snowflake/23-snowflake-elt/README.en.md) | Semi-Senior (Cloud DW) | ✅ Implemented (`26 passed`) | Snowflake (`COPY INTO`, Streams, Tasks, Dynamic Tables) |
| **24** | [finanzas/24-market-risk-backtesting](projects/extras/finanzas/24-market-risk-backtesting/README.en.md) | Vertical (Finance) | ✅ Implemented (`55 passed`) | Python, Pandas, NumPy, SciPy (VaR/CVaR/Kupiec), Parquet |
| **25** | [data-science/25-nlp-ticket-classification](projects/extras/data-science/25-nlp-ticket-classification/README.en.md) | Specialization (NLP) | ✅ Implemented (`33 passed`) | Python, `scikit-learn`, `SafeJSON` (`SHA-256`), PII Masking, Rust |
| **26** | [geoespacial/26-geospatial-pipeline](projects/extras/geoespacial/26-geospatial-pipeline/README.en.md) | Vertical (GIS) | ✅ Implemented (`56 passed`) | GeoPandas, Shapely, `pyproj`, GeoParquet |
| **27** | [energia/27-oil-gas-decline-curves](projects/extras/energia/27-oil-gas-decline-curves/README.en.md) | Vertical (Oil & Gas) | ✅ Implemented (`33 passed`) | Python, SciPy (Arps + EUR P90/P50/P10), Parquet, Rust |
| **28** | [mineria/28-mining-grade-model](projects/extras/mineria/28-mining-grade-model/README.en.md) | Vertical (Mining) | ✅ Implemented (`57 passed`) | Python, SciPy (`cKDTree`, Variogram, Kriging vs IDW) |
| | **Extras Subtotal (`16`–`28`)** | **13/13 active** | **✅ 468 passed** | **Rootless OCI Docker & Podman · OWASP A01–A10 · 0 SAST/compliance findings** |

---

## Repository Structure

```text
Proyectos/
├── readme.md                              # Master index (Español)
├── README.en.md                           # Master index (English)
├── README.fr.md                           # Index (Français)
├── README.pt.md                           # Índice (Português)
├── LICENSE                                # MIT License — Lucho (@luchoxiii)
├── docs/
│   ├── architecture/                      # Global diagrams & multi-cloud maps
│   ├── decisions/                         # Architecture Decision Records (ADRs)
│   └── images/                            # Dashboards, UI & benchmark screenshots
├── rust_core/                             # Native Rust crate (portfolio_fast_core)
├── scripts/
│   └── run_portfolio_suite.py             # Automated multi-project test + SAST suite
└── projects/
    ├── junior/                            # ✅ 01–05 (README.md, README.en.md, LICENSE)
    │   ├── 01-retail-etl/
    │   ├── 02-gcp-data-lake/
    │   ├── 03-azure-data-factory/
    │   ├── 04-retail-data-warehouse/
    │   └── 05-multi-api-ingestion/
    ├── semi-senior/                       # ✅ 06–10 (README.md, README.en.md, LICENSE)
    │   ├── 06-databricks-lakehouse/
    │   ├── 07-bigquery-warehouse/
    │   ├── 08-spark-processing/
    │   ├── 09-kafka-gcp-streaming/
    │   └── 10-dataops-orchestration/
    ├── senior/                            # ✅ 11–15 (README.md, README.en.md, LICENSE)
    │   ├── 11-multicloud-lakehouse/
    │   ├── 12-fintech-realtime-platform/
    │   ├── 13-enterprise-data-governance/
    │   ├── 14-devsecops-iac/
    │   └── 15-enterprise-data-platform/
    └── extras/                            # ✅ 16–28 multi-level & verticals (README.md, README.en.md, LICENSE)
        ├── advanced/                      # ✅ 16–20 (Advanced Cloud & Capstone)
        ├── snowflake/                     # ✅ 23 (Snowflake ELT)
        ├── data-science/                  # ✅ 21, 22, 25 (Graphs, GraphRAG, NLP)
        ├── finanzas/                      # ✅ 24 (Market Risk & Backtesting)
        ├── geoespacial/                   # ✅ 26 (GIS & GeoParquet)
        ├── energia/                       # ✅ 27 (Oil & Gas)
        └── mineria/                       # ✅ 28 (Mining / Geostatistics)
```

---

## Technologies & Rust Acceleration

| Area | Technologies & Tools |
| :--- | :--- |
| **Languages** | Python 3.11+, SQL, Rust (native FFI), PowerShell, Bash |
| **Native Rust Acceleration** | [`rust_core` (`portfolio_fast_core`)](rust_core/README.md) for parallel SHA-256 PII, CRC32/Salting, and CWE-1236 + `orjson` + `Polars` (with portable pure-Python fallback) |
| **Processing** | Pandas, PyArrow, Polars, Apache Spark, PySpark, Apache Flink, Apache Beam |
| **Cloud** | AWS, Microsoft Azure, Google Cloud Platform (GCP), Databricks |
| **Data Warehouse** | BigQuery, Snowflake, Amazon Redshift, Azure SQL, PostgreSQL |
| **Lakehouse & Formats** | Delta Lake, Apache Iceberg v2 (UniForm), Parquet (Snappy/ZSTD), GeoParquet, JSON/JSONL, CSV |
| **Storage** | Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage |
| **Streaming** | Apache Kafka 3.8 KRaft, Amazon Kinesis, Google Pub/Sub, Dataflow, Flink CEP |
| **Orchestration & DataOps** | Apache Airflow 2.10, Cloud Composer, AWS MWAA, Azure Data Factory, dbt |
| **Quality & Governance** | Great Expectations, Unity Catalog, Microsoft Purview, GCP Dataplex, RBAC/ABAC, GDPR, PCI-DSS |
| **Containers & IaC** | Docker, Podman (rootless OCI `Containerfile`), Compose, Kubernetes, Terraform, GitHub Actions |
| **Graphs, AI & BI** | Neo4j 5, GraphRAG, scikit-learn, SciPy, GeoPandas, Power BI, Looker Studio |

---

## Detailed Level Guides

Each tier includes its own complete bilingual documentation (`ES` + `EN`) with Mermaid architecture diagrams, design rationales, multi-cloud compatibility matrices, Docker/Podman commands, and verified test counts:

- **Junior Level (`01`–`05`):** [projects/junior/README.en.md](projects/junior/README.en.md) | [Español](projects/junior/README.md)
- **Semi-Senior Level (`06`–`10`):** [projects/semi-senior/README.en.md](projects/semi-senior/README.en.md) | [Español](projects/semi-senior/README.md)
- **Senior Level (`11`–`15`):** [projects/senior/README.en.md](projects/senior/README.en.md) | [Español](projects/senior/README.md)
- **Multi-Level Extras & Verticals (`16`–`28`):** [projects/extras/README.en.md](projects/extras/README.en.md) | [Español](projects/extras/README.md)
- **Shared Native Rust Core:** [rust_core/README.md](rust_core/README.md)

---

## Docker & Podman Reproducibility

All **28 implemented projects (`01`–`28`)** ship with an **OCI-standard `Containerfile`** referencing fully-qualified images (`docker.io/...`), runnable identically in **Docker** and **Podman** as a **non-root user (`appuser`, UID `10001`)**.

```bash
# Build any project (identical in Docker and Podman)
docker build -t <project>:latest -f Containerfile .
podman build -t <project>:latest -f Containerfile .

# Run the automated portfolio test + SAST suite across all 28 active projects
python scripts/run_portfolio_suite.py
```

---

## Architecture, Quality, Security & Observability Standards

### Architecture Principles
- **Separation of concerns:** independent extraction, validation/quarantine, transformation, loading, and serving modules.
- **Strict idempotency & reprocessing:** rerunning batches or backfills never produces duplicates (`UPSERT`, `MERGE`, `delete+insert`, `row_ids`, or Delta replay).
- **Multi-cloud portability:** open table formats (Parquet, Delta Lake, Iceberg v2) and externalized configuration.
- **Data contracts:** schema, type, duplicate-header, and evolution enforcement.

### Quality, Security (OWASP Top 10 / PCI-DSS / GDPR) & Observability
- **Data quality:** completeness, uniqueness, domain/range validity, SLA freshness, financial reconciliation, and traceable quarantine/DLQ.
- **Verified security:** zero hardcoded secrets (`.env` gitignored / cloud Secret Managers / ADC / Managed Identity / OIDC), Deny-by-Default RBAC, SHA-256 PII pseudonymization & dynamic masking, Luhn anti-PAN blocking, Path Traversal (`CWE-22`), SQLi (`CWE-89`), Command Injection (`CWE-78`), CSV Formula Injection (`CWE-1236`), DoS (`CWE-400`/`CWE-674`), and SSRF (`OWASP A10`) protections.
- **Observability:** structured logs, run/task audit tables, latency percentiles (`p50`/`p95`/`p99`), throughput, and SLA/quality alerts.

---

## Completion Criteria

A project is marked complete only when it satisfies all criteria:

- [x] Bilingual README (`ES` + `EN`) with goal, architecture, and rationale.
- [x] Architecture and dataflow diagrams.
- [x] Modular, typed, versioned code with reproducible synthetic datasets.
- [x] Rootless OCI `Containerfile` compatible with Docker and Podman.
- [x] Unit, integration, and OWASP security tests (`pytest -W error`).
- [x] Data quality gates, quarantine/DLQ, and verified idempotency.
- [x] Zero exposed secrets plus cloud governance & cost analysis.
- [x] Step-by-step **Multi-Cloud Integration Guides (`AWS`, `Microsoft Azure`, and `Google Cloud Platform`)** with service-mapping matrices in both `README.md` and `README.en.md` across all 28 projects (`01`–`28`).

---

## Official Resources

- [Python](https://docs.python.org/3/) · [Rust](https://doc.rust-lang.org/) · [PostgreSQL](https://www.postgresql.org/docs/)
- [Apache Spark](https://spark.apache.org/docs/latest/) · [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Apache Kafka](https://kafka.apache.org/documentation/)
- [Databricks](https://docs.databricks.com/) · [Delta Lake](https://docs.delta.io/) · [Apache Iceberg](https://iceberg.apache.org/docs/latest/)
- [Google Cloud BigQuery](https://cloud.google.com/bigquery/docs) · [Azure Data Factory](https://learn.microsoft.com/azure/data-factory/) · [AWS S3 / EMR / Redshift](https://docs.aws.amazon.com/)
- [Terraform](https://developer.hashicorp.com/terraform/docs) · [dbt](https://docs.getdbt.com/) · [Great Expectations](https://docs.greatexpectations.io/) · [Snowflake](https://docs.snowflake.com/) · [Neo4j](https://neo4j.com/docs/)

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii)) — Data Science / Machine Learning / Data Engineering
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Portfolio:** [luchoxiii.github.io](https://luchoxiii.github.io)
- **License:** Published under the official **[MIT License](LICENSE)** (`Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the license terms.
