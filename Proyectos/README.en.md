# Semi-Senior Projects — Data Engineering Portfolio (`06`–`10`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **5 intermediate/advanced (Semi-Senior-level)** Data Engineering projects built to multi-cloud production standards (**Databricks, AWS, Azure, and GCP**): **Medallion Lakehouse with Delta Lake & Unity Catalog**, **Modern Data Stack on BigQuery + dbt + Looker Studio**, **Distributed Processing with Apache Spark / PySpark**, **Event-Driven Streaming with Kafka + GCP Pub/Sub + Dataflow (Apache Beam)**, and **End-to-End DataOps Orchestration with Apache Airflow + dbt + CI/CD**.

Every project ships with **verified Data Governance** (PII masking/pseudonymization, least-privilege RBAC, GDPR retention policies, FinOps/governance tagging, traceable quarantine/DLQ), **OWASP Top 10 / CWE** security controls, strict automated tests (`pytest -W error`: **120 passed, 0 failed, 0 warnings**), and **100% reproducibility on both Docker and Podman** via rootless OCI `Containerfile` definitions (`USER appuser`, UID `10001`).

---

## Architectural Map of the 5 Projects

```mermaid
flowchart TB
    P6["06. Databricks Lakehouse<br/>Medallion Bronze/Silver/Gold + Delta ACID + Unity Catalog"]
    P7["07. BigQuery Warehouse<br/>Modern Data Stack ELT (GCS + BigQuery + Incremental dbt + Looker Studio)"]
    P8["08. Spark Processing<br/>Distributed PySpark Compute (Skew/Salting + Broadcast + AQE + EMR/Databricks)"]
    P9["09. Kafka & GCP Streaming<br/>Event-Driven Kappa Architecture (Kafka/PubSub + Dataflow Beam + BigQuery + DLQ)"]
    P10["10. DataOps Orchestration<br/>Airflow DAGs + dbt + PostgreSQL/Cloud SQL/RDS + Cloud Composer/MWAA + CI/CD"]

    P6 --> P7 --> P8 --> P9 --> P10
```

---

## Comparison Matrix: What Each Project Does, Architecture Used, and Why

| # | Project | What It Does | Architecture Used | Why This Architecture Was Chosen | Supported Clouds / Engines | Container / Local Orchestration |
| :-: | :--- | :--- | :--- | :--- | :--- | :--- |
| **06** | [06-databricks-lakehouse](06-databricks-lakehouse/README.en.md) | Implements a real Delta Lake Medallion Lakehouse (`Bronze → Silver ACID MERGE → Gold`) with Time Travel, `OPTIMIZE Z-ORDER`, Unity Catalog governance, and Databricks Asset Bundles (DAB). | **3-Layer Medallion Lakehouse** + **Delta ACID MERGE** + **Unity Catalog Governance**. | Combines low-cost Data Lake storage with ACID transactions, Time Travel, and schema enforcement; cleanly separates immutable raw data from pseudonymized Silver tables and PII-free Gold BI marts. | **Azure Databricks (ADLS Gen2)**, **AWS Databricks (S3)**, **GCP Databricks (GCS)** + local `delta-rs` engine | `Containerfile` (**Docker** & **Podman**) |
| **07** | [07-bigquery-warehouse](07-bigquery-warehouse/README.en.md) | Builds a dimensional BigQuery Data Warehouse powered by **dbt** (`staging → intermediate → marts` with partitioned/clustered incremental `MERGE`), reconciliation tests, and Looker Studio queries. | **Modern Data Stack Dimensional ELT** (GCS → BigQuery Raw → dbt Staging/Intermediate/Marts → Looker Studio). | Leverages BigQuery's serverless elasticity by pushing version-controlled SQL transformations into dbt, cutting query costs through daily partitioning + clustering while enforcing automated lineage and financial reconciliation tests. | **GCP (BigQuery + Cloud Storage + Looker Studio)** + zero-cost local SQLite/Parquet analytical engine | `Containerfile` (**Docker** & **Podman**) |
| **08** | [08-spark-processing](08-spark-processing/README.en.md) | Processes multi-format datasets (CSV, JSONL, Parquet) with **Apache Spark / PySpark**, diagnoses and mitigates **data skew** (Salting + AQE `skewJoin`), optimizes joins via `F.broadcast`, computes 7-day rolling windows, and writes Hive-partitioned Parquet. | **Distributed Batch Processing (Apache Spark / PySpark)** + **AQE + Salting + Broadcast Join + Parquet Quarantine**. | Solves high-volume bottlenecks and hot-key skew that overwhelm single-node engines, delivering drastic latency improvements and balanced partitions backed by inspectable physical plans (`.explain`). | **AWS EMR (S3/s3a)**, **Azure Databricks (ADLS/abfss)**, **GCP Dataproc (GCS)** + local engine + `Containerfile.spark` | `Containerfile` + `Containerfile.spark` (**Docker** & **Podman**) |
| **09** | [09-kafka-gcp-streaming](09-kafka-gcp-streaming/README.en.md) | Ingests and processes real-time order events with strict JSON Schema validation, PII-redacted **Dead-Letter Queue (DLQ)** routing, retries, deduplication, partition watermarks, *allowed lateness*, 1-minute tumbling windows, and operational alerts. | **Event-Driven Streaming (Kappa Architecture)** — Kafka KRaft / GCP Pub/Sub → Apache Beam / Dataflow → BigQuery + DLQ. | Delivers low-latency continuous processing (sub-millisecond p95 locally, near-real-time in Dataflow) resilient to duplicates and late-arriving data (*at-least-once* + deduplicated canonical views) while isolating malformed payloads in DLQ. | **GCP (Pub/Sub + Dataflow / Beam + BigQuery)** + **Apache Kafka 3.8 KRaft** + local in-memory broker | `Containerfile` + `docker-compose.yml` Kafka KRaft (**Docker** & **Podman**) |
| **10** | [10-dataops-orchestration](10-dataops-orchestration/README.en.md) | Orchestrates daily pipelines and idempotent date-range backfills with **Apache Airflow**, **dbt**, **PostgreSQL**, automated quality gates, exponential backoff retries, timeouts, SLA alerts, an operational runbook, and GitHub Actions CI/CD. | **DataOps & Declarative Orchestration** (Airflow DAGs + TaskGroups + dbt + PostgreSQL + CI/CD Quality Gate). | Industrializes the end-to-end pipeline lifecycle by decoupling orchestration, SQL modeling, and automated testing, enabling deterministic historical backfills and safe deployment to managed cloud orchestrators. | **GCP Cloud Composer + Cloud SQL**, **AWS MWAA + RDS**, **Azure Database for PostgreSQL** + local Compose stack | `Containerfile` + `compose.yaml` Airflow + PostgreSQL 16 (**Docker** & **Podman**) |

---

## Detailed Project Breakdown

### 06. Databricks & Delta Lake Medallion Lakehouse ([EN](06-databricks-lakehouse/README.en.md) | [ES](06-databricks-lakehouse/README.md))
- **Goal:** Implement a three-layer Lakehouse (`bronze.orders_raw`, `silver.orders`, `silver.orders_quarantine`, `gold.daily_sales_summary`, `gold.category_performance`) featuring ACID transactions, Time Travel, Z-ORDER compaction, Unity Catalog, and Databricks Asset Bundles (`databricks.yml`).
- **Key Cloud & Governance Highlights:**
  - Notebooks fully compatible with **Unity Catalog Shared (`USER_ISOLATION`), Single-User, and Serverless (DBR 15.4 LTS+)** using `F.col("_metadata.file_path")` (replacing UC-incompatible `input_file_name()`), native SQL `MERGE INTO`/`OPTIMIZE`, `s3a://` → `s3://` normalization for AWS UC, portable Volumes (`/Volumes/...`), and optional **Auto Loader (`cloudFiles`)**.
  - **ANSI Mode-safe** casts (`try_cast` / `try_to_date`), runtime guard preventing hashing of already-masked emails (`***@...`), idempotent SQL `MERGE INTO` quarantine with explicit `rejection_reason`, and masked emails.
  - Unity Catalog governance with `CREATE TABLE/VOLUME IF NOT EXISTS` before `SET MASK` (`mask_raw_email` + `mask_email_hash`), `SET TAGS`, `delta.enableChangeDataFeed = true`, and strict RBAC (`etl_service_principals`, `privacy_officer`, `data_engineers`, `data_analysts`, `bi_service_principal`).
  - `databricks.yml` defining `job_clusters` (`data_security_mode: USER_ISOLATION`) and dedicated cloud targets (`dev-azure`, `dev-aws`, `dev-gcp`, `prod-azure`, `prod-aws`, `prod-gcp`) with zero hardcoded workspace hosts.
- **Primary CLI:** `lakehouse-etl` (`--validate-governance`, `--optimize`, `--json-summary`).

### 07. Advanced BigQuery Data Warehouse + dbt ([EN](07-bigquery-warehouse/README.en.md) | [ES](07-bigquery-warehouse/README.md))
- **Goal:** Build a dimensional BigQuery Data Warehouse using **dbt** (`stg_*`, `int_orders_enriched`, `dim_customers`, `dim_products`, incremental `MERGE` `fct_orders`, `mart_daily_kpis`, `mart_customer_ltv`) with `data_tests`, `unit_tests`, singular revenue/LTV reconciliation tests, and Looker Studio analytics queries.
- **Key Cloud & Governance Highlights:**
  - Idempotent `setup_bigquery.ps1` / `setup_bigquery.sh` and `cleanup_bigquery.ps1` enabling required GCP APIs, passing consistent `--location` to `bq mk` and `bq query`, waiting for IAM propagation, and revoking project IAM bindings before deleting the Service Account.
  - GDPR-bounded retention (`default_table_expiration_days = 90` on `raw_retail`), BigQuery FinOps/governance `+labels` in `dbt_project.yml`, model/column governance `meta` (`owner`, `data_steward`, `classification`, `pii`, `retention_days`), and an authorized PII-masked view (`vw_customer_ltv_masked`) for BI consumers.
  - Zero-cost local SQLite (`WAL` + `busy_timeout`) + partitioned Parquet engine mirroring the dbt DAG.
- **Primary CLI:** `bq-warehouse` (`--validate-dbt`, `--show-kpis`, `--json-summary`).

### 08. Distributed Processing with Apache Spark / PySpark ([EN](08-spark-processing/README.en.md) | [ES](08-spark-processing/README.md))
- **Goal:** Execute and benchmark distributed multi-format transformations (CSV, JSONL, Parquet) showcasing **data skew mitigation** (skew ratio reduced from **8.05x → 1.07x**), **AQE + Broadcast Join + Early Aggregation** optimization (**~17x** local benchmark speedup), rolling calendar windows, and Hive-partitioned Snappy Parquet output.
- **Key Cloud & Governance Highlights:**
  - `spark_job.py` runnable both as a Python package and as a standalone `spark-submit` job on **AWS EMR**, **Azure Databricks**, and **GCP Dataproc** (`--input-base`, `--output-base`, `--quarantine-base`).
  - `submit_emr_step.ps1` / `submit_emr_step.sh` enforcing S3 encryption at rest (`--sse AES256`, `spark.hadoop.fs.s3a.server-side-encryption-algorithm=AES256`) and passing EMR steps via a temporary JSON file (`--steps file://...`, avoiding PowerShell 5.1 quote-stripping).
  - `databricks_job.json` configured with Unity Catalog `data_security_mode: SINGLE_USER`, `spark.sql.ansi.enabled=true`, `custom_tags`, and `base_parameters`; notebook parameterized with multi-cloud widgets and explicit `StructType` schemas.
  - ANSI-safe casts (`try_cast`/`try_to_date`), `NaN`/`Infinity` filtering, Parquet quarantine with `rejection_reason`, and `customer_id_sha256` pseudonymization.
- **Primary CLI:** `spark-benchmark` (`--validate-spark`, `--rows 10000`, `--json-summary`).

### 09. Real-Time Streaming: Kafka + GCP Pub/Sub + Dataflow ([EN](09-kafka-gcp-streaming/README.en.md) | [ES](09-kafka-gcp-streaming/README.md))
- **Goal:** Build an event-driven streaming pipeline featuring strict JSON Schema contract validation (`order_event.schema.json`), partitioned producer/consumer, **Dead-Letter Queue (DLQ)**, exponential backoff retries, deduplication, partition watermarks, *allowed lateness*, 1-minute tumbling windows, and throughput/latency telemetry (`p50`/`p95`/`p99`).
- **Key Cloud & Governance Highlights:**
  - `setup_gcp_streaming.ps1` / `setup_gcp_streaming.sh` and `cleanup_gcp_streaming.ps1` granting mandatory IAM roles to the **Pub/Sub Service Agent** (`gcp-sa-pubsub.iam.gserviceaccount.com`) required for real GCP DLQ delivery, provisioning a least-privilege **Dataflow worker Service Account** (`sa-dataflow-streaming`), and supporting `-BqLocation` plus 2-digit GCP regions.
  - Apache Beam / Dataflow pipeline (`dataflow_pipeline.py`) with picklable top-level `DoFn` classes (zero closures), `save_main_session=True`, `service_account_email`, `use_public_ips=False`, and `AfterWatermark(late=AfterCount(1))`.
  - Automatic PII/token redaction (`redact_pii_payload`) before persisting raw payloads to DLQ; BigQuery tables with `partition_expiration_days = 30` on `dlq_events`, `365` on events/windows, governance `labels`, and canonical deduplicated views (`vw_events_deduplicated`, `vw_window_metrics_latest`).
- **Primary CLI:** `stream-pipeline` (`--validate-streaming`, `--events 1500`, `--json-summary`).

### 10. End-to-End DataOps & Orchestration ([EN](10-dataops-orchestration/README.en.md) | [ES](10-dataops-orchestration/README.md))
- **Goal:** Operationalize batch pipelines with production DataOps practices: modular **Apache Airflow** DAGs (daily `TaskGroup` DAG + parameterized manual backfill DAG), **dbt** transformations on **PostgreSQL**, automated quality gates, run/task audit tables, SLA alerting, an operational runbook (`docs/OPERATIONAL_RUNBOOK.md`), and GitHub Actions CI/CD.
- **Key Cloud & Governance Highlights:**
  - Full `DB_BACKEND=postgres` execution via `psycopg` supporting **GCP Cloud SQL** Unix sockets (`/cloudsql/...`), **AWS RDS**, and **Azure Database for PostgreSQL** (`sslmode`, `sslrootcert`, `lock_timeout=10000`, `statement_timeout=60000`), alongside local SQLite with `WAL` + `busy_timeout`.
  - Portable `DBT_PROJECT_DIR` detection in the daily DAG (Cloud Composer `/home/airflow/gcs/data/dbt`, AWS MWAA `/usr/local/airflow/dags/dbt`, local `/opt/airflow/dbt`), `--target-path /tmp/dbt_target`, and `sla_miss_callback`; `compose.yaml` configured with `PYTHONPATH=/opt/airflow/src`.
  - Multi-target `deploy_dataops.ps1` (`local-compose`, `gcp-composer`, and `aws-mwaa` with `--sse AES256`).
  - Cloud-managed-user-safe PostgreSQL DDL (`DO $$`), `COMMENT ON TABLE`/`COLUMN`, read-only BI role `dataops_bi_readonly`, TLS-enforced dbt `prod` target (`sslmode: require`), and dbt `meta` governance annotations.
- **Primary CLI:** `dataops-orchestrator` (`--validate-dataops`, `--date 2025-03-01`, `--start-date 2025-03-01 --end-date 2025-03-03`, `--json-summary`).

---

## Multi-Cloud Compatibility Matrix

| Project | AWS | Databricks | Azure | GCP | Zero-Cost Local Runtime |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **06-databricks-lakehouse** | AWS Databricks (`s3://` / Volumes) | Unity Catalog (`USER_ISOLATION`) + DAB + DBR 15.4+ | Azure Databricks (`abfss://` / Volumes) | GCP Databricks (`gs://` / Volumes) | `delta-rs` + PyArrow |
| **07-bigquery-warehouse** | — | — | — | GCS + BigQuery + dbt + Looker Studio | SQLite WAL + Parquet |
| **08-spark-processing** | EMR (`spark-submit` + S3 SSE) | Jobs API + UC `SINGLE_USER` | ADLS Gen2 (`abfss://`) + Databricks | Dataproc (`gs://`) | Local distributed engine / `Containerfile.spark` |
| **09-kafka-gcp-streaming** | — | — | — | Pub/Sub (+ DLQ IAM) + Dataflow + BigQuery | In-memory broker / Kafka 3.8 KRaft |
| **10-dataops-orchestration** | MWAA (S3 SSE) + RDS PostgreSQL | — | Azure Database for PostgreSQL | Cloud Composer + Cloud SQL (`/cloudsql/`) | Airflow Compose / SQLite WAL |

---

## Reproducibility with Docker and Podman

All Semi-Senior projects include an **OCI-standard `Containerfile`** compatible without modification in both **Docker** and **Podman**, executing as a **non-root user (`appuser`, UID `10001`)**. Additionally:
- `08-spark-processing` provides `Containerfile.spark` bundling Apache Spark 3.5 + JDK for real containerized PySpark execution.
- `09-kafka-gcp-streaming` provides `docker-compose.yml` running hardened **Apache Kafka 3.8.1 KRaft** (`127.0.0.1`, `cap_drop: ALL`, `no-new-privileges:true`).
- `10-dataops-orchestration` provides `compose.yaml` running hardened **Apache Airflow 2.10.4 + PostgreSQL 16.6** (`127.0.0.1`, `PYTHONPATH`, `DBT_TARGET_PATH`).

### Equivalent Commands (Docker vs Podman)

From any of the 5 project folders (`06-databricks-lakehouse` through `10-dataops-orchestration`):

```bash
# 1. Create local environment file (never commit .env)
cp .env.example .env

# 2. Build OCI container image (works identically in Docker and Podman)
docker build -t <project-name>:latest -f Containerfile .
# or with Podman:
podman build -t <project-name>:latest -f Containerfile .

# 3. Start local companion services (Kafka KRaft in 09; Airflow + PostgreSQL in 10)
docker compose up -d
# or with Podman:
podman compose up -d
```

### Quick Container Run Examples

| Project | Docker Command | Podman Command |
| :--- | :--- | :--- |
| **06-databricks-lakehouse** | `docker run --rm --env-file .env databricks-lakehouse:latest --validate-governance` | `podman run --rm --env-file .env databricks-lakehouse:latest --validate-governance` |
| **07-bigquery-warehouse** | `docker run --rm --env-file .env bq-warehouse:latest --validate-dbt` | `podman run --rm --env-file .env bq-warehouse:latest --validate-dbt` |
| **08-spark-processing** | `docker run --rm --env-file .env spark-processing:latest --validate-spark` | `podman run --rm --env-file .env spark-processing:latest --validate-spark` |
| **09-kafka-gcp-streaming** | `docker run --rm --env-file .env kafka-streaming:latest --validate-streaming` | `podman run --rm --env-file .env kafka-streaming:latest --validate-streaming` |
| **10-dataops-orchestration** | `docker run --rm --env-file .env dataops-orchestration:latest --validate-dataops` | `podman run --rm --env-file .env dataops-orchestration:latest --validate-dataops` |

---

## Verified Data Governance & OWASP Security Controls

Every Semi-Senior project enforces both static and runtime governance and security checks backed by automated tests:

- **PII Protection & Masking:** deterministic `SHA-256` pseudonymization across Silver/Staging/Curated layers (`06`, `07`, `08`, `10`), active dynamic column masking via `SET MASK` in Unity Catalog (`06`), authorized masked BigQuery BI view `vw_customer_ltv_masked` (`07`), masked emails in CSV quarantine exports (`06`, `07`, `10`), and PII/token redaction in streaming DLQ payloads (`09`).
- **Least-Privilege RBAC (OWASP A01):** strict role separation in Unity Catalog (`privacy_officer`, `data_engineers`, `data_analysts`, `bi_service_principal`), dataset-scoped IAM in BigQuery, dedicated Dataflow worker Service Account (`roles/dataflow.worker`), Pub/Sub Service Agent IAM for DLQ forwarding, and read-only PostgreSQL BI role `dataops_bi_readonly`.
- **Retention, Lineage & Classification:** Unity Catalog `SET TAGS` + `delta.enableChangeDataFeed` (`06`), `default_table_expiration_days = 90` + dbt `+labels` + `meta` tags in BigQuery (`07`), `partition_expiration_days` (`30d` DLQ / `365d` events) in streaming (`09`), and PostgreSQL `COMMENT ON TABLE` + dbt `meta` + `ops.dag_run_audit`/`ops.task_run_audit`/`ops.sla_alerts` (`10`).
- **OWASP Top 10 / CWE Controls:**
  - `A01 / CWE-22`: strict path containment (`is_relative_to`) preventing Path Traversal across Delta tables, Hive Parquet, quarantine, and staging files.
  - `A02 / CWE-798 / CWE-319`: zero hardcoded secrets (automated scanning across Python, SQL, YAML, JSON, Bash, and PowerShell), encryption at rest (`--sse AES256`), and enforced TLS (`sslmode=require`/`verify-full`, `oauth`/ADC).
  - `A03 / CWE-78 / CWE-89 / CWE-1236`: 100% parameterized SQL, PowerShell `[ValidatePattern]` parameter validation on all `.ps1` scripts, and CSV Formula Injection neutralization across all quarantine/DLQ exports.
  - `A04 / CWE-400 / CWE-674`: file/event size caps (`MAX_INPUT_FILE_MB`, `MAX_EVENT_BYTES`), backfill range limits (366 days), and deeply nested JSON DoS protection.
  - `A05 / CWE-250`: rootless containers (`USER appuser`) and `127.0.0.1`-bound Compose services with `cap_drop: ALL` and `no-new-privileges:true`.
  - `A10 / CWE-918`: anti-SSRF HTTPS webhook validation in `10-dataops-orchestration`.

---

## Quality Verification & Test Results

| Project | Tests (`pytest -W error`) | Static & Governance Validation | SAST & Compliance |
| :--- | :---: | :--- | :---: |
| **06-databricks-lakehouse** | **16 passed** | `lakehouse-etl --validate-governance` OK (7 checks) | 0 findings |
| **07-bigquery-warehouse** | **19 passed** | `bq-warehouse --validate-dbt` OK (DAG + governance + SQL) | 0 findings |
| **08-spark-processing** | **16 passed** | `spark-benchmark --validate-spark` OK (EMR + Databricks + ANSI + Parquet) | 0 findings |
| **09-kafka-gcp-streaming** | **19 passed** | `stream-pipeline --validate-streaming` OK (Kafka + Pub/Sub + Beam + BQ + Rust) | 0 findings |
| **10-dataops-orchestration** | **50 passed** | `dataops-orchestrator --validate-dataops` OK (12 checks) | 0 findings |
| **Semi-Senior Total (`06`–`10`)** | **120 passed, 0 failed** | **6/6 `.ps1` scripts verified via PowerShell AST** | **0 findings** |

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** All projects in this directory are published under the authorship, supervision, and license of the **luchoxiii/Data-Engineering** repository (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
