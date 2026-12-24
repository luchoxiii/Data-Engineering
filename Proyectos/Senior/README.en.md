# Senior Projects — Data Engineering Portfolio (`11`–`15`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **5 enterprise-grade (Senior-level)** Data Engineering platforms architected for multi-cloud production, low-latency streaming, DevSecOps automation, and regulatory compliance (**AWS, Azure, GCP, and Databricks**): **Multi-Cloud Enterprise Lakehouse with Delta Lake + Apache Iceberg v2 (UniForm) & Terraform (`11`)**, **Real-Time Fintech Platform with Apache Kafka + Apache Flink CEP + Delta Lake + BigQuery/Redshift (`12`)**, **Enterprise Data Governance & Quality Platform (`13`)**, **DevSecOps & Infrastructure as Code (`14`)**, and **End-to-End Enterprise Data Platform (`15`)**.

All **5 implemented projects (`11`–`15`)** feature **optional native Rust acceleration** (`portfolio_fast_core` / `orjson` with transparent pure-Python fallback), **verified governance & compliance** (Deny-by-Default RBAC, PCI-DSS anti-PAN, dynamic PII masking, GDPR retention & purge, immutable WORM auditing, Policy-as-Code, and lineage), **OWASP Top 10 / CWE** security controls, strict automated tests (`pytest -W error`: **121 passed, 0 failed, 0 warnings**), and **100% reproducibility on both Docker and Podman** via rootless OCI `Containerfile` definitions (`USER appuser`, UID `10001`).

---

## Architectural Map of the 5 Projects

```mermaid
flowchart TB
    P11["11. Multi-Cloud Lakehouse<br/>AWS S3 + Azure ADLS Gen2 + GCP GCS<br/>Delta Lake + Apache Iceberg v2 (UniForm) + Terraform + FinOps"]
    P12["12. Fintech Real-Time Platform<br/>Kafka KRaft + Apache Flink Stateful CEP + Delta Ledger<br/>BigQuery / Redshift + PCI-DSS Anti-PAN + Replay"]
    P13["13. Enterprise Data Governance<br/>Catalog + Glossary + Great Expectations + Lineage DAG<br/>RBAC/ABAC + GDPR Purge + Unity Catalog / Purview / Dataplex"]
    P14["14. DevSecOps & GitOps IaC<br/>Multi-Env Terraform (dev/staging/prod) + Restricted Kubernetes<br/>GitHub Actions OIDC/Trivy + Policy-as-Code + Drift + WORM Rollback"]
    P15["15. End-to-End Enterprise Data Platform<br/>Batch + Streaming (Kafka/Airflow/dbt) + Atomic Medallion Parquet<br/>Deny-by-Default RBAC + Luhn Anti-PAN + SLO/FinOps + Terraform"]

    P11 --> P12 --> P13 --> P14 --> P15
```

---

## Comparison Matrix: What Each Project Does, Architecture Used, and Why

| # | Project | Status | What It Does | Architecture Used | Why This Architecture Was Chosen | Supported Clouds / Engines | Container / Local Orchestration |
| :-: | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **11** | [11-multicloud-lakehouse](11-multicloud-lakehouse/README.en.md) | ✅ Implemented | Unifies multi-cloud ingestion (AWS S3, Azure ADLS Gen2, GCP GCS) across Bronze/Silver/Gold layers with cross-cloud deduplication, Time Travel, federated RBAC catalog, FinOps TCO modeling, and Terraform IaC modules. | **Multi-Cloud Medallion Lakehouse + UniForm Open Table Formats** (single Parquet data file + parallel Delta Lake and Apache Iceberg v2 metadata). | Eliminates vendor lock-in and multi-cloud egress/storage duplication: writes Snappy Parquet once while exposing both Delta Lake and Iceberg v2 metadata governed through a centralized federated catalog. | **AWS (S3 + KMS + IAM)**, **Azure (ADLS Gen2 HNS + Entra ID)**, **GCP (GCS + SA)** + local PyArrow/SQLite WAL engine + **Terraform** | `Containerfile` (**Docker** & **Podman**) |
| **12** | [12-fintech-realtime-platform](12-fintech-realtime-platform/README.en.md) | ✅ Implemented | Processes tokenized financial transactions in real time with stateful fraud detection (4 rules + CEP), partition watermarks, PCI-safe DLQ, immutable Delta Lake ledger, idempotent replay, and analytical serving. | **Stateful Event-Driven Kappa Architecture** (Kafka KRaft → Flink CEP / RocksDB `EXACTLY_ONCE` → Delta Lake Ledger + BigQuery / Redshift Serving). | Delivers sub-millisecond local fraud scoring (`p95 ~0.15 ms`, `EXACTLY_ONCE` in Flink) while maintaining an immutable Delta Lake audit ledger to replay updated rules without duplicating transactions or alerts. | **Apache Kafka 3.8 KRaft**, **Apache Flink 1.19 (SQL + PyFlink)**, **GCP BigQuery**, **AWS Redshift** + local WAL/Delta engine | `Containerfile` + `compose.yaml` Kafka KRaft + Flink (**Docker** & **Podman**) |
| **13** | [13-enterprise-data-governance](13-enterprise-data-governance/README.en.md) | ✅ Implemented | Centralizes dataset inventory, business glossary, **Great Expectations** suites, dataset/column lineage, **RBAC/ABAC** dynamic PII masking, immutable audit logs, and **GDPR** retention purge. | **Data Governance Control Plane & Policy-as-Code** (declarative YAML metadata + DQ engine + Deny-by-Default RBAC + Unity Catalog / Purview / Dataplex blueprints). | Turns data governance into version-controlled, CI/CD-verified, multi-cloud portable code—enforcing auditable compliance (GDPR/SOX) and active PII protection before data reaches BI consumers. | **Databricks Unity Catalog**, **Microsoft Purview (Azure)**, **GCP Dataplex AutoDQ**, **dbt** + local SQLite WAL engine | `Containerfile` (**Docker** & **Podman**) |
| **14** | [14-devsecops-iac](14-devsecops-iac/README.en.md) | ✅ Implemented | Automates secure multi-environment (`dev`, `staging`, `prod`) provisioning with **Terraform** modules (KMS/S3/DynamoDB lock), `restricted` **Kubernetes**, GitHub Actions OIDC+Trivy, Policy-as-Code scanner, SHA-256 drift engine, deterministic rollback, and WORM auditing. | **Multi-Env GitOps & Shift-Left DevSecOps** (Policy-as-Code + `prod` approval gate + SHA-256 Drift/Rollback + SQLite WORM). | Eliminates configuration drift and insecure deployments at PR time (*shift-left*), blocking `0.0.0.0/0`, `:latest`, root pods, and hardcoded secrets before `apply` with deterministic snapshot rollbacks. | **Terraform**, **Kubernetes**, **GitHub Actions (OIDC/Trivy)**, **AWS / Azure / GCP** + local Policy-as-Code engine | `Containerfile` + **Kubernetes / Kustomize** manifests (**Docker** & **Podman**) |
| **15** | [15-enterprise-data-platform](15-enterprise-data-platform/README.en.md) | ✅ Implemented | Consolidates unified Batch + Streaming ingestion with UTC watermarks and DLQ, Medallion Lakehouse on atomic Parquet with readback verification, dbt 1.11+, Airflow, Terraform, Deny-by-Default RBAC, Luhn anti-PAN, SLO observability, and FinOps modeling. | **Unified Enterprise Medallion Platform (Batch + Streaming + DataOps + RBAC + SLO/FinOps + IaC)**. | Integrates every production portfolio pattern into a single reference platform featuring exact financial reconciliation (`Silver == Gold`), currency segregation, WORM auditing, and FinOps visibility. | **AWS (S3/KMS/IAM/Terraform)**, **Apache Kafka 3.8 KRaft**, **Apache Airflow**, **dbt 1.11+**, **PostgreSQL 16**, **PyArrow** | `Containerfile` + `compose.yaml` Postgres 16 + Kafka KRaft (**Docker** & **Podman**) |

---

## Detailed Project Breakdown

### 11. Multi-Cloud Enterprise Lakehouse ([EN](11-multicloud-lakehouse/README.en.md) | [ES](11-multicloud-lakehouse/README.md))
- **Goal:** Ingest heterogeneous data (CSV and JSON/JSONL) from **AWS S3**, **Azure ADLS Gen2**, and **GCP GCS** into a unified Lakehouse (`bronze.orders_raw` → `silver.orders_unified` → `gold.executive_cloud_kpis`) using interoperable open table formats (**Delta Lake + Apache Iceberg v2** over shared Parquet files) with zero physical duplication.
- **Key Cloud, IaC & Governance Highlights:**
  - Real `EXECUTION_MODE=cloud` downloading from and syncing committed layers back to **AWS S3 (`boto3`)**, **Azure ADLS Gen2 (`DataLakeServiceClient` + `DefaultAzureCredential`)**, and **GCP GCS (`google-cloud-storage`)**, failing fast if SDKs are missing.
  - **4 hardened Terraform modules:** AWS S3 with SSE-KMS, scoped `kms:Decrypt`/`kms:GenerateDataKey*` IAM policy, and mandatory HTTPS bucket policy (`aws:SecureTransport`); Azure ADLS Gen2 with HNS, TLS 1.2, `shared_access_key_enabled = false`, `storage_use_azuread = true`, and Managed Identity; GCP GCS with Uniform Bucket-Level Access and enforced public access prevention; `governance_catalog` module declaring external locations and RBAC policies.
  - Contiguous Delta Lake transaction logs starting at version `0`, validated Iceberg v2 `partition-specs`, WAL-hardened federated SQLite catalog (`busy_timeout=10s`), Deny-by-Default RBAC, and multi-cloud **FinOps** egress cost estimator.
- **Primary CLI:** `multicloud-lakehouse` (`--validate-multicloud`, `--finops-report`, `--format-matrix`, `--format both`, `--mode local|cloud`, `--json-summary`).

### 12. Real-Time Fintech Platform ([EN](12-fintech-realtime-platform/README.en.md) | [ES](12-fintech-realtime-platform/README.md))
- **Goal:** Detect financial fraud in real time across synthetic tokenized transactions using 4 stateful rules (`HIGH_AMOUNT_ANOMALY`, `CARD_VELOCITY_BURST`, `IMPOSSIBLE_TRAVEL`, `HIGH_RISK_MCC_SPIKE`), per-partition watermarks, `allowed_lateness`, redacted DLQ, and replayable Delta Lake ledger.
- **Key Cloud, Streaming & PCI-DSS Highlights:**
  - Real **`ConfluentKafkaBroker`** (`acks=all`, `enable.idempotence=True`, SASL/TLS, delivery verification on `flush()`) plus real serving sinks for **GCP BigQuery** (`insert_rows_json` with idempotent `row_ids`) and **Amazon Redshift** (`psycopg` with `sslmode=require`), alongside local SQLite WAL serving.
  - Hardened `compose.yaml` running **Apache Kafka 3.8.1 KRaft** with **dual listeners** (`127.0.0.1:9092` for host clients + internal `kafka:29092` for Flink) and **Apache Flink 1.19** with RocksDB and `EXACTLY_ONCE` checkpointing.
  - `flink/fraud_detection_job.sql` featuring FX normalization to USD (`v_transactions_usd`), `HOP` sliding windows, `MATCH_RECOGNIZE` CEP, and all 4 fraud rules; `reprocess_from_delta_ledger` atomically updates both `transactions_ledger` and `fraud_alerts`.
  - **PCI-DSS compliance:** Luhn detection blocking raw PANs in payloads/notes, Rust-accelerated `SHA-256` token hashing, and automatic DLQ redaction.
- **Primary CLI:** `fintech-platform` (`--validate-fintech`, `--events 5000`, `--load-test`, `--reprocess`, `--mode memory|kafka`, `--warehouse sqlite|bigquery|redshift`, `--json-summary`).

### 13. Enterprise Data Governance & Quality Platform ([EN](13-enterprise-data-governance/README.en.md) | [ES](13-enterprise-data-governance/README.md))
- **Goal:** Operate an enterprise data governance control plane covering dataset inventory (`owner`, `steward`, `classification`, `retention_days`, `sla_freshness_hours`), business glossary, **Great Expectations** suites, acyclic dataset/column lineage, **RBAC/ABAC** dynamic masking, and compliance reporting.
- **Key Cloud, Compliance & GDPR Highlights:**
  - **Real GDPR retention purge (`--purge-expired`):** strictly RBAC-enforced (`purge_expired` granted exclusively to `privacy_officer`, blocking `data_steward`, `data_engineer`, and `bi_analyst` with immutable audit logging).
  - **Immutable `audit_access_log`** protected by SQLite `BEFORE UPDATE` / `BEFORE DELETE` abort triggers, `freshness_sla_met` persisted in SQLite (`dq_evaluations`) and CSV summaries, and WAL-hardened concurrent SQLite connections (`busy_timeout=10s`).
  - Production blueprints & deployable automation via `scripts/deploy_governance.ps1` (`-DryRun` or live execution): **Databricks Unity Catalog** (`CREATE TABLE IF NOT EXISTS` + `SET MASK` including `etl_service_principals` and `privacy_officer` + `SET TAGS` + `GRANT`), **Microsoft Purview** (Entra ID), and **GCP Dataplex AutoDQ**, plus real SDK wiring for `GOVERNANCE_MODE=cloud`.
- **Primary CLI:** `governance-platform` (`--validate-governance`, `--lineage orders_silver`, `--purge-expired crm_customers_raw --role privacy_officer`, `--json-summary`).

### 14. Multi-Environment DevSecOps & GitOps IaC ([EN](14-devsecops-iac/README.en.md) | [ES](14-devsecops-iac/README.md))
- **Goal:** Automate secure multi-environment (`dev`, `staging`, `prod`) infrastructure provisioning with modular **Terraform** (KMS-encrypted S3 remote state + DynamoDB locking), **Kubernetes** (`restricted` Pod Security Admission, *default-deny* `NetworkPolicy`, Kustomize overlays), **GitHub Actions** (OIDC, Trivy, `terraform validate`, manual `prod` gate), **Policy-as-Code** scanner (`TF-001..004`, `K8S-001..003`, `CI-001`, `SEC-001`), SHA-256 **drift** engine, deterministic **rollback** plans, and **WORM** SQLite WAL audit ledger.
- **Primary CLI:** `devsecops-iac` (`--validate-devsecops`, `--env dev|staging|prod`, `--action plan|apply`, `--approval-ticket CHG-202601`, `--rollback-snapshot <id>`, `--json-summary`).

### 15. End-to-End Enterprise Data Platform ([EN](15-enterprise-data-platform/README.en.md) | [ES](15-enterprise-data-platform/README.md))
- **Goal:** Deliver a full capstone uniting **Batch + Streaming** ingestion with UTC watermarks, late-event tolerance, and **DLQ**, **Medallion Lakehouse** (`Bronze → Silver → Gold`) with **atomic Parquet writes + readback verification**, **dbt 1.11+** (`env_var()`, `data_tests:`), **Airflow** orchestration, **Terraform** KMS/TLS IaC, **Deny-by-Default RBAC** (`analyst` default), **Luhn anti-PAN** protection, **SLO/SLA** observability (`p50`/`p95`/`p99`), **FinOps** TCO estimation, and **WORM** audit logs.
- **Primary CLI:** `enterprise-platform` (`--validate-platform`, `--batch-rows 120`, `--stream-events 80`, `--role analyst|engineer|admin`, `--finops-report`, `--json-summary`).

---

## Multi-Cloud Compatibility Matrix

| Project | AWS | Databricks | Azure | GCP | Zero-Cost Local Runtime |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **11-multicloud-lakehouse** | S3 + KMS + IAM + Terraform | Unity Catalog / Delta UniForm | ADLS Gen2 (HNS) + Entra ID + Terraform | GCS + SA + Terraform | PyArrow + Delta/Iceberg v2 + SQLite WAL |
| **12-fintech-realtime-platform** | Redshift + Kafka/MSK | Delta Lake Ledger | — | BigQuery + DDL/BI | Kafka KRaft + Flink Compose / Local WAL engine |
| **13-enterprise-data-governance** | — | Unity Catalog (`SET MASK` + RBAC) | Microsoft Purview (Entra ID) | GCP Dataplex AutoDQ | Local Catalog/DQ/RBAC/GDPR SQLite WAL |
| **14-devsecops-iac** | EKS + S3 State + DynamoDB Lock + KMS + IAM | — | AKS + Key Vault + Entra ID | GKE + Secret Manager + IAM | Policy-as-Code + WORM Drift/Rollback + Docker/Podman |
| **15-enterprise-data-platform** | S3 + KMS + IAM + MWAA + Terraform | Medallion Parquet Lakehouse | ADLS Gen2 + AKS + Purview | GCS + Dataflow + BigQuery + Composer | Batch+Stream + PyArrow Parquet + SQLite WAL + Compose |

---

## Reproducibility with Docker and Podman

All implemented Senior projects include an **OCI-standard `Containerfile`** using fully-qualified image references (`docker.io/...`), compatible without modification in both **Docker** and **Podman**, executing as a **non-root user (`appuser`, UID `10001`)**. Additionally:
- `12-fintech-realtime-platform` provides a hardened `compose.yaml` running **Apache Kafka 3.8.1 KRaft** (dual host/internal listeners) + **Apache Flink 1.19** (`127.0.0.1`, `cap_drop: ALL`, `no-new-privileges:true`, RocksDB `EXACTLY_ONCE`).
- Every project automatically detects native Rust acceleration (`portfolio_fast_core` and `orjson`) and falls back transparently to pure Python on any Linux/ARM container without native libraries.

### Equivalent Commands (Docker vs Podman)

From any implemented project folder (`11-multicloud-lakehouse` through `15-enterprise-data-platform`):

```bash
# 1. Create local environment file (never commit .env)
cp .env.example .env

# 2. Build OCI container image (works identically in Docker and Podman)
docker build -t <project-name>:latest -f Containerfile .
# or with Podman:
podman build -t <project-name>:latest -f Containerfile .

# 3. Start Kafka + Flink stack in project 12
docker compose up -d
# or with Podman:
podman compose up -d
```

### Quick Container Run Examples

| Project | Docker Command | Podman Command |
| :--- | :--- | :--- |
| **11-multicloud-lakehouse** | `docker run --rm --env-file .env multicloud-lakehouse:latest --validate-multicloud` | `podman run --rm --env-file .env multicloud-lakehouse:latest --validate-multicloud` |
| **12-fintech-realtime-platform** | `docker run --rm --env-file .env fintech-platform:latest --validate-fintech` | `podman run --rm --env-file .env fintech-platform:latest --validate-fintech` |
| **13-enterprise-data-governance** | `docker run --rm --env-file .env governance-platform:latest --validate-governance` | `podman run --rm --env-file .env governance-platform:latest --validate-governance` |
| **14-devsecops-iac** | `docker run --rm --env-file .env devsecops-iac:latest --validate-devsecops --json-summary` | `podman run --rm --env-file .env devsecops-iac:latest --validate-devsecops --json-summary` |
| **15-enterprise-data-platform** | `docker run --rm --env-file .env enterprise-platform:latest --validate-platform --json-summary` | `podman run --rm --env-file .env enterprise-platform:latest --validate-platform --json-summary` |

---

## Verified Data Governance & OWASP / PCI-DSS / GDPR Security Controls

- **Deny-by-Default RBAC / ABAC (OWASP A01):** federated catalog auditing every `ALLOW`/`DENY` decision (`11`) and YAML-driven policy engine backed by trigger-protected immutable audit logs (`13`).
- **PII Protection, PCI-DSS & GDPR (OWASP A02):** zero plaintext PII across Bronze/Silver/Gold/quarantine (`11`), Luhn anti-PAN blocking + DLQ redaction + Rust-accelerated SHA-256 tokenization (`12`), role-based dynamic masking in Python & Unity Catalog (`privacy_officer` + `etl_service_principals`), and auditable GDPR retention purge (`13`).
- **OWASP Top 10 / CWE Controls:**
  - `A01 / CWE-22`: strict path containment (`is_relative_to`) preventing Path Traversal across Delta/Iceberg tables, cloud staging, quarantine, and compliance reports.
  - `A02 / CWE-798 / CWE-319`: zero hardcoded cloud secrets or raw PANs in the repository; KMS + enforced HTTPS on AWS S3, Entra ID + `shared_access_key_enabled = false` + `TLS1_2` on Azure ADLS, `sslmode=require` on Redshift, and `uniform_bucket_level_access` on GCP GCS.
  - `A03 / CWE-78 / CWE-89 / CWE-1236`: parameterized SQL + identifier allowlists, PowerShell `[ValidatePattern]` on every `.ps1` script, and Rust-accelerated CSV Formula Injection neutralization.
  - `A04 / CWE-400 / CWE-674`: `MAX_INPUT_FILE_MB` / `MAX_EVENT_BYTES` caps, duplicate CSV header / JSON key rejection, and deeply nested JSON DoS protection.
  - `A05 / CWE-250`: rootless containers (`USER appuser`) and `127.0.0.1`-bound Compose services with `cap_drop: ALL` and `no-new-privileges:true`.

---

## Quality Verification & Test Results

| Project | Status | Tests (`pytest -W error`) | Static & Governance Validation | SAST & Compliance |
| :--- | :---: | :---: | :--- | :---: |
| **11-multicloud-lakehouse** | ✅ Implemented | **25 passed** | `multicloud-lakehouse --validate-multicloud` OK (11 checks, 4 Terraform modules) | 0 findings |
| **12-fintech-realtime-platform** | ✅ Implemented | **34 passed** | `fintech-platform --validate-fintech` OK (11 checks, Flink/Kafka/PCI-DSS) | 0 findings |
| **13-enterprise-data-governance** | ✅ Implemented | **21 passed** | `governance-platform --validate-governance` OK (13 checks, UC/Purview/Dataplex/GDPR) | 0 findings |
| **14-devsecops-iac** | ✅ Implemented | **23 passed** | `devsecops-iac --validate-devsecops` OK (12 checks, Terraform/K8s/OIDC/WORM) | 0 findings |
| **15-enterprise-data-platform** | ✅ Implemented | **18 passed** | `enterprise-platform --validate-platform` OK (7 checks, Terraform/Airflow/dbt/Compose/WORM) | 0 findings |
| **Verified Senior Total (`11`–`15`)** | **5/5 active** | **121 passed, 0 failed** | **5/5 `.ps1` scripts verified via PowerShell AST** | **0 findings** |

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** All projects in this directory are published under the authorship, supervision, and license of the **luchoxiii/Data-Engineering** repository (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
