# 12. Real-Time Fintech Platform (Kafka + Apache Flink + Delta Lake + BigQuery/Redshift)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** real-time synthetic financial transaction processing platform featuring **stateful fraud detection** (sliding velocity windows, impossible-travel CEP, high-amount & high-risk MCC anomalies), immutable **Delta Lake** historical audit ledger, **BigQuery/Redshift** serving, **PCI-DSS** hygiene (zero real PANs, `SHA-256` tokenized cards), and load testing with `p50/p95/p99` latency, throughput, and rule precision/recall/F1 metrics.

---

## Architecture Pattern

**Stateful Event-Driven Fintech Platform (Apache Kafka + Apache Flink CEP/Sliding Windows + Delta Lake Immutable Audit Ledger + BigQuery/Redshift Serving + Real-Time Fraud Alerting)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Tokenized Ingestion & Event Broker"]
        TX["Tokenized Transactions<br/>(PCI-DSS: ACC-SYN / TOK · Zero Raw PAN)"]
        KAFKA["Apache Kafka KRaft<br/>(acks=all · SASL/TLS · CRC32 Partitioning)"]
    end

    subgraph TB2["Trust Boundary 2: Stateful Event-Time CEP Engine"]
        CEP["Stateful Event-Time CEP<br/>(Watermarks · tx_id Dedup · Luhn Anti-PAN)"]
        RULES["4 Fraud Rules & Retroactive Retractions<br/>(60s Velocity · 180s Impossible Travel · High Amount · Risk MCC)"]
    end

    subgraph TB3["Trust Boundary 3: Transactional Outbox & Immutable Ledger"]
        OUTBOX["Transactional Outbox<br/>(fintech.fraud.alerts · Idempotent Delivery)"]
        DELTA["Delta Lake Ledger<br/>(transactions_hist · _delta_log · Atomic Replay)"]
    end

    subgraph TB4["Trust Boundary 4: Analytical Serving & PCI Quarantine"]
        SERVING["Analytical Serving & BI<br/>(SQLite WAL / BigQuery / Redshift)"]
        DLQ["Redacted PCI DLQ<br/>(fintech.transactions.dlq · CWE-1236 CSV)"]
    end

    TX --> KAFKA
    KAFKA --> CEP
    CEP -- "PAN / Invalid / Late" --> DLQ
    CEP --> RULES
    RULES --> OUTBOX
    RULES --> DELTA
    OUTBOX --> SERVING
    DELTA --> SERVING
    DELTA -. "Atomic Replay (--reprocess)" .-> CEP
```

---

## Key Deliverables

- **Strict Event Contract & PCI-DSS Controls:** [schemas/transaction_event_v1.schema.json](schemas/transaction_event_v1.schema.json) (`additionalProperties: false`, synthetic `ACC-SYN-...` accounts and `TOK-...` tokens; Luhn raw-PAN detector & DLQ redaction).
- **Production Apache Flink Jobs (`flink/`):**
  - [flink/fraud_detection_job.sql](flink/fraud_detection_job.sql): Flink SQL with `WATERMARK`, 60s `HOP` sliding window, and `MATCH_RECOGNIZE` impossible-travel CEP.
  - [flink/pyflink_job.py](flink/pyflink_job.py): PyFlink Table API job with RocksDB `EXACTLY_ONCE` checkpointing and 24h state TTL.
- **Rust-Accelerated Local Stateful Engine (`src/fintech_platform/`):**
  - Accelerated with **`orjson`** (Rust SIMD JSON) and **`portfolio_fast_core`** (`crc32_partition`, `SHA-256`, `CWE-1236`), with automatic pure-Python fallback.
  - Per-partition Event-Time watermarks, pre-state `tx_id` deduplication, 4 weighted fraud rules with exact **Precision / Recall / F1**, immutable **Delta Lake** ledger, and idempotent Delta reprocessing (`--reprocess`).
- **Serving Warehouse, BI & Guarantees:** [sql/01_bigquery_redshift_ddl.sql](sql/01_bigquery_redshift_ddl.sql) (BigQuery DDL), [sql/02_fintech_analytics_bi.sql](sql/02_fintech_analytics_bi.sql) (BigQuery BI), [sql/03_redshift_ddl.sql](sql/03_redshift_ddl.sql) (Amazon Redshift Provisioned/Serverless DDL), [sql/04_redshift_analytics_bi.sql](sql/04_redshift_analytics_bi.sql) (Redshift BI), [dashboards/fintech_fraud_dashboard.json](dashboards/fintech_fraud_dashboard.json), and [docs/GUARANTEES_AND_REPROCESSING.md](docs/GUARANTEES_AND_REPROCESSING.md).
- **Hardened Stack:** [compose.yaml](compose.yaml) (dual-listener Kafka KRaft + Flink JobManager/TaskManager bound to `127.0.0.1`, `no-new-privileges`, `cap_drop: [ALL]`), [Containerfile.flink](Containerfile.flink) (Flink 1.19 + `flink-sql-connector-kafka`, `USER flink`), and rootless [Containerfile](Containerfile) (`USER appuser`).

---

## Local Reproducible Execution & Load Testing

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Audit Flink SQL/PyFlink, Kafka Compose, PCI-DSS, and OWASP controls (11 checks)
fintech-platform --validate-fintech

# 2. Run 2,000-transaction real-time stream with fraud detection & Precision/Recall/F1
fintech-platform --events 2000 --json-summary

# 3. Run 10,000-transaction load test
fintech-platform --load-test --json-summary

# 4. Reprocess historical Delta Lake ledger without duplicating rows or alerts
fintech-platform --reprocess --json-summary

# 5. Run functional, load, and PCI/OWASP security test suite
pytest -q
```

---

## Rust Integration & Native Acceleration

This project accelerates its real-time streaming and sanitization hot path with the shared native Rust crate [`portfolio_fast_core`](../../../rust_core/README.md) (`cdylib` + `ctypes` C-ABI, zero external Rust crate dependencies) and **`orjson`** (Rust SIMD JSON, included in core dependencies and the `.[rust]` extra):

- **Accelerated modules & primitives in `src/fintech_platform/`:**
  - `src/fintech_platform/broker.py`: imports `crc32_partition` from `portfolio_fast_core` for deterministic Kafka-compatible event partitioning.
  - `src/fintech_platform/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_token_sha256`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/fintech_platform/flink_engine.py` for SHA-256 tokenization and `CWE-1236` CSV/DLQ sanitization.
  - `src/fintech_platform/schema.py` & `src/fintech_platform/flink_engine.py`: use `orjson` (`dumps`/`loads` and `OPT_SORT_KEYS`) for high-throughput transaction parsing/serialization and canonical Delta ledger hashing.
- **Building & installing `rust_core` (optional):**
  ```powershell
  # Windows (PowerShell 5.1+, from this project root)
  Push-Location ..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Containers (from this project root)
  (cd ../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../rust_core
  ```
  *(On macOS copy `libportfolio_fast_core.dylib`. Install the `orjson` extra via `pip install -e ".[rust]"`.)*
- **Automatic pure-Python fallback & runtime verification:** Whenever `portfolio_fast_core` or `orjson` is absent (such as minimal rootless containers or CI without Rust), the engine automatically falls back to pure Python (`zlib.crc32`, `hashlib`, `CWE-1236` sanitization, and stdlib `json`) with zero external build dependencies. Runtime status is surfaced in `--json-summary` (`rust_acceleration`) and via:
  ```powershell
  python -c "from fintech_platform.security import rust_acceleration_status; print(rust_acceleration_status())"
  fintech-platform --events 2000 --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Native vs. Portable Coverage in this Repository:** This project includes **native connectors** for **Apache Kafka** (`confluent-kafka` with TLS/`SASL_SSL`), **Apache Flink 1.19** (`flink/fraud_detection_job.sql`, `flink/pyflink_job.py`, `Containerfile.flink`, `compose.yaml`), **Google BigQuery** (`google-cloud-bigquery` + `sql/01_bigquery_redshift_ddl.sql` + `sql/02_fintech_analytics_bi.sql`), and **Amazon Redshift** (`psycopg[binary]` TLS `require` + `sql/03_redshift_ddl.sql` + `sql/04_redshift_analytics_bi.sql`), automated via `scripts/deploy_fintech.ps1`. On **Microsoft Azure**, the repo's `confluent-kafka` and Flink jobs connect directly to the **Azure Event Hubs Kafka-compatible endpoint**, paired with portable compute/serving equivalents (AKS/HDInsight on AKS + ADLS Gen2 Delta + Synapse/Fabric/Azure Databricks).

### Multi-Cloud Service Mapping

| Capability | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Repo Support |
| :--- | :--- | :--- | :--- | :--- |
| **Streaming Event Bus** | Amazon MSK (Managed Streaming for Apache Kafka, `SASL_SSL`/IAM) | Azure Event Hubs (Kafka protocol endpoint `SASL_SSL` on port `9093`) | Managed Service for Apache Kafka (or Pub/Sub + Dataflow) | **Native** (`confluent-kafka` + `flink/fraud_detection_job.sql`) |
| **Stateful Stream & CEP Engine** | Amazon Managed Service for Apache Flink / Flink on EKS | Apache Flink on AKS (Flink Kubernetes Operator) / HDInsight on AKS | Apache Flink on GKE / Dataproc / Dataflow | **Native** (`flink/pyflink_job.py`, `Containerfile.flink`) |
| **Immutable Ledger & RocksDB Checkpoints** | Amazon S3 (Delta Lake `transactions_hist` + S3A checkpoints) | Azure ADLS Gen2 (`abfss://` Delta Lake + checkpoints) | Google Cloud Storage (`gs://` Delta Lake + checkpoints) | **Native local / Portable cloud** (`DELTA_LEDGER_DIR`) |
| **Analytical Serving Warehouse & BI** | Amazon Redshift Provisioned / Serverless (`sql/03_redshift_ddl.sql`) | Azure Synapse Analytics / Microsoft Fabric / Azure Databricks SQL | Google BigQuery (`sql/01_bigquery_redshift_ddl.sql` + Looker Studio) | **Native** on AWS Redshift & GCP BigQuery · **Portable** on Azure |
| **IAM, OIDC, KMS & Secrets (PCI-DSS)** | IAM Roles / EKS IRSA + AWS KMS + Secrets Manager | Entra ID Managed Identity / Workload Identity + Azure Key Vault | Workload Identity Federation / ADC + Cloud KMS + Secret Manager | **Native** (zero real PANs, env-injected credentials only) |
| **IaC & Observability** | Terraform `hashicorp/aws` / EKS + CloudWatch + Prometheus/Grafana | Terraform `hashicorp/azurerm` / AKS + Azure Monitor + Prometheus | Terraform `hashicorp/google` / GKE + Cloud Monitoring + Cloud Trace | **Portable** + `dashboards/fintech_fraud_dashboard.json` |

### Local Kafka KRaft + Apache Flink Stack (Podman / Docker Compose)

```powershell
# Start hardened Kafka KRaft + Flink JobManager/TaskManager bound to 127.0.0.1
.\scripts\deploy_fintech.ps1 -Target local-compose -ContainerCli podman
```
Flink Web UI binds strictly to `http://127.0.0.1:8081` and Kafka to `127.0.0.1:9092`. For live cloud connectivity, install `pip install -e ".[cloud]"` (or `.[kafka,bigquery,redshift,flink]`).

### AWS Integration

**Native in repo:** Amazon Redshift connector (`psycopg[binary]`, `--warehouse redshift`), dedicated Redshift DDL/BI (`sql/03_redshift_ddl.sql`, `sql/04_redshift_analytics_bi.sql`), `deploy_fintech.ps1 -Target redshift-ddl`, and Kafka client compatible with **Amazon MSK**.

1. **Federated authentication & Secrets Manager retrieval (zero hardcoded secrets):**
   ```powershell
   aws sso login --profile fintech-prod
   $env:AWS_PROFILE = "fintech-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verify <AWS_ACCOUNT_ID>

   # Provision private S3 bucket for RocksDB checkpoints and Delta ledger
   aws s3api create-bucket --bucket "fintech-delta-checkpoints-<AWS_ACCOUNT_ID>" --region $env:AWS_REGION
   aws s3api put-public-access-block --bucket "fintech-delta-checkpoints-<AWS_ACCOUNT_ID>" `
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

   # Load Redshift ETL password into memory from AWS Secrets Manager
   $env:PGPASSWORD = aws secretsmanager get-secret-value --secret-id "fintech/prod/redshift-etl" --query SecretString --output text
   $env:REDSHIFT_PASSWORD = $env:PGPASSWORD
   ```
2. **Apply Amazon Redshift DDL (enforces `PGSSLMODE=require`):**
   ```powershell
   .\scripts\deploy_fintech.ps1 -Target redshift-ddl `
     -RedshiftHost "<cluster>.<region>.redshift.amazonaws.com" `
     -RedshiftPort 5439 `
     -RedshiftDb fintech `
     -RedshiftUser fintech_etl `
     -RedshiftSchema fintech_realtime
   ```
3. **Connect to Amazon MSK (`SASL_SSL`) and stream into Redshift:**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:WAREHOUSE_MODE = "redshift"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<msk-broker-1>:9096,<msk-broker-2>:9096"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-512"
   $env:KAFKA_SASL_USERNAME = "<msk-scram-user>"
   $env:KAFKA_SASL_PASSWORD = aws secretsmanager get-secret-value --secret-id "fintech/prod/msk-scram" --query SecretString --output text
   $env:REDSHIFT_HOST = "<cluster>.<region>.redshift.amazonaws.com"
   $env:REDSHIFT_USER = "fintech_etl"

   fintech-platform --mode kafka --warehouse redshift --events 5000 --json-summary
   ```
4. **Distributed Flink on AWS:** Push `Containerfile.flink` to Amazon ECR and deploy `flink/pyflink_job.py` / `flink/fraud_detection_job.sql` on **Amazon Managed Service for Apache Flink** or **Amazon EKS** (Flink Kubernetes Operator) with RocksDB checkpoints stored in `s3a://fintech-delta-checkpoints-<AWS_ACCOUNT_ID>/checkpoints/`.

### Microsoft Azure Integration

**Native (broker) + Portable (compute/serving):** Both `confluent-kafka` and `flink/fraud_detection_job.sql` / `flink/pyflink_job.py` connect natively to **Azure Event Hubs' Kafka-compatible endpoint** (`SASL_SSL`, port `9093`); Delta Lake and RocksDB checkpoints persist to **ADLS Gen2**, while BI serving maps portably to **Azure Synapse Analytics / Microsoft Fabric / Azure Databricks**.

1. **Entra ID login & provision Kafka-enabled Event Hubs + topics:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-fintech-prod --location eastus2
   az eventhubs namespace create --name "<eh-fintech-prod>" --resource-group rg-fintech-prod --location eastus2 --sku Standard --enable-kafka true
   az eventhubs eventhub create --name fintech.transactions.raw --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 6
   az eventhubs eventhub create --name fintech.fraud.alerts --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 6
   az eventhubs eventhub create --name fintech.transactions.dlq --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 3
   ```
2. **Inject Event Hubs Kafka credentials from Azure Key Vault (zero secrets in Git):**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<eh-fintech-prod>.servicebus.windows.net:9093"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "PLAIN"
   $env:KAFKA_SASL_USERNAME = '$ConnectionString'
   $env:KAFKA_SASL_PASSWORD = az keyvault secret show --vault-name "<kv-fintech-prod>" --name "eh-kafka-connstr" --query value -o tsv
   ```
3. **Run Apache Flink on AKS and serve via Synapse / Fabric / Azure Databricks:**
   ```powershell
   az acr build --registry "<acr_fintech_prod>" --image fintech-flink:1.19 --file Containerfile.flink .
   az aks get-credentials --resource-group rg-fintech-prod --name aks-fintech-prod
   # Submit flink/pyflink_job.py to the AKS Flink cluster with checkpoints at abfss://delta@<adls_account>.dfs.core.windows.net/checkpoints
   ```
   Expose the ADLS Gen2 Delta Lake ledger (`transactions_hist`) directly in **Azure Databricks SQL**, **Microsoft Fabric Lakehouse**, or **Azure Synapse Serverless** reusing the analytical KPIs from `sql/02_fintech_analytics_bi.sql`.

### Google Cloud Platform (GCP) Integration

**Native in repo:** BigQuery Python connector (`google-cloud-bigquery`, `--warehouse bigquery`), partitioned/clustered DDL & BI SQL (`sql/01_bigquery_redshift_ddl.sql`, `sql/02_fintech_analytics_bi.sql`), and `deploy_fintech.ps1 -Target bigquery-ddl`.

1. **Authenticate via ADC / Workload Identity Federation & provision BigQuery + GCS:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   # Hardened GCS bucket for RocksDB checkpoints and Delta audit ledger
   gcloud storage buckets create "gs://fintech-delta-checkpoints-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention

   # Apply partitioned BigQuery DDL
   .\scripts\deploy_fintech.ps1 -Target bigquery-ddl `
     -GcpProjectId "<GCP_PROJECT_ID>" `
     -BqLocation US `
     -BqDataset fintech_realtime
   ```
2. **Connect to GCP Managed Service for Apache Kafka and load into BigQuery:**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:WAREHOUSE_MODE = "bigquery"
   $env:BQ_PROJECT_ID = "<GCP_PROJECT_ID>"
   $env:BQ_DATASET = "fintech_realtime"
   $env:BQ_LOCATION = "US"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<gcp-managed-kafka-bootstrap>:9092"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"

   fintech-platform --mode kafka --warehouse bigquery --events 5000 --json-summary
   ```
3. **Distributed Flink on GKE / Dataproc & BI:** Push `Containerfile.flink` to **Artifact Registry**, submit `flink/pyflink_job.py` to **GKE** (Flink Kubernetes Operator) or **Dataproc** with checkpoints on `gs://fintech-delta-checkpoints-<GCP_PROJECT_ID>/checkpoints/`, and bind **Looker Studio** to `sql/02_fintech_analytics_bi.sql` + `dashboards/fintech_fraud_dashboard.json`.

> **Fail-closed distributed runtime policy:** Running `fintech-platform --engine-runtime flink_cluster` intentionally blocks silent local Python simulation so production workloads execute strictly on a real Apache Flink cluster. See [docs/GUARANTEES_AND_REPROCESSING.md](docs/GUARANTEES_AND_REPROCESSING.md) for `EXACTLY_ONCE` semantics and Delta replay.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
