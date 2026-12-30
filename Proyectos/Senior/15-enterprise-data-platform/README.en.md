# Project 15 — End-to-End Enterprise Data Platform (Senior Level / Capstone)

> **Author:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **License:** MIT License (`LICENSE`)  
> **Documentación en español:** [README.md](README.md)

Senior capstone consolidating an **End-to-End Enterprise Data Platform**: unified **Batch + Streaming** ingestion with UTC watermarks, late-event tolerance and **DLQ**, **Medallion Lakehouse (`Bronze -> Silver -> Gold`)** over **atomic Parquet with readback verification**, **dbt 1.11+** marts, **Airflow** orchestration, **Terraform** IaC, **RBAC *Deny-by-Default*** governance + Luhn anti-PAN + **WORM** auditing, **SLO/SLA** observability (`p50`/`p95`/`p99`), and **FinOps** cost modeling.

---

## Architecture Pattern

This project implements a **Unified Batch + Streaming Medallion Lakehouse Architecture with RBAC Governance, SLO/FinOps Observability, and IaC**:

```mermaid
flowchart LR
    B["Batch Orders<br/>(CSV / ERP)"] --> ING["Ingestion & Contracts<br/>(UTC, Luhn Anti-PAN, Dedup)"]
    S["Streaming Events<br/>(Kafka / Partitions + Watermark)"] --> ING
    ING -- "Invalid / PAN / Sub-cent" --> DLQ["Dead Letter Queue (DLQ)"]
    ING --> BRZ["Bronze Parquet<br/>(Write + Readback + Atomic Swap)"]
    BRZ --> SLV["Silver Parquet + SQLite WAL<br/>(PII Masked + Conditional UPSERT)"]
    SLV --> GLD["Gold Marts & dbt 1.11+<br/>(Segregated by Region & Currency)"]
    GLD --> SRV["RBAC Deny-by-Default Serving<br/>(analyst / engineer / admin)"]
    GLD --> OBS["SLO Observability + FinOps<br/>+ WORM SQLite Audit"]
```

### Why this architecture?
- **Unified lossless ingestion:** Handles batch loads and late-arriving streaming events within watermark tolerance using canonical UTC timestamps and deterministic deduplication.
- **Financial & storage integrity:** Rejects sub-cent rounded prices, missing discount values, and `DECIMAL(14,2)` overflows; verifies every Parquet write via *readback* before atomic replacement; reconciles `Silver` vs `Gold` within `0.01`.
- **Security & compliance by design:** Least-privilege `analyst` default role under RBAC *Deny-by-Default*, automatic credit-card PAN blocking (Luhn check), CSV injection sanitization (CWE-1236), KMS/TLS-only Terraform, and immutable WORM audit logs.
- **Optional Rust acceleration:** Uses `portfolio_fast_core` (PyO3) for bulk CSV sanitization and SHA-256 PII hashing with seamless pure-Python fallback.

---

## Quick Local Run

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 1. Validate entire stack (Terraform, Airflow DAG, dbt, Compose, Containerfile, AST, secrets)
.\.venv\Scripts\enterprise-platform.exe --validate-platform --json-summary

# 2. Run end-to-end platform (Batch + Streaming + Medallion + SLO + FinOps + RBAC Serving)
.\.venv\Scripts\enterprise-platform.exe --batch-rows 120 --stream-events 80 --role analyst --finops-report --json-summary

# 3. Execute test suite (warnings as errors)
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Docker & Podman Reproducibility (Rootless OCI)

```bash
# Docker
docker build -t luchoxiii/enterprise-data-platform:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/enterprise-data-platform:1.0.0 --batch-rows 100 --stream-events 60 --json-summary

# Podman (native rootless)
podman build -t luchoxiii/enterprise-data-platform:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/enterprise-data-platform:1.0.0 --validate-platform --json-summary

# Local auxiliary stack (PostgreSQL 16 + Kafka 3.8 KRaft bound to 127.0.0.1)
docker compose -f compose.yaml up -d   # or: podman compose -f compose.yaml up -d
```

---

## OWASP Top 10 (2021) & CWE Security Controls

| Standard / CWE | Enforced Security Control | Verification & Evidence |
| :--- | :--- | :--- |
| **OWASP A01** — Broken Access Control / **`CWE-22`** | **Deny-by-Default RBAC** (`authorize_action()` with least-privilege `analyst` default role across `analyst` / `engineer` / `admin`), `safe_subpath()` path-traversal guards (`CWE-22`), scoped Medallion S3 IAM policy (`bronze/*`, `silver/*`, `gold/*`), and fail-closed `EXECUTION_MODE=cloud`. | `src/enterprise_platform/security.py`, `terraform/main.tf`, `tests/test_security.py` |
| **OWASP A02** — Cryptographic Failures / PCI-DSS & **`CWE-798`** | **Luhn anti-PAN** card-number blocking (`contains_pan_card()` routing raw PANs to DLQ), `SHA-256` PII hashing & email masking, SSE-KMS S3 with annual key rotation & `DenyInsecureTransport` TLS-only policy, `dbt/profiles.yml` `sslmode: verify-full` in `prod`, and zero hardcoded credentials (`env_var()`). | `src/enterprise_platform/security.py`, `ingestion.py`, `dbt/profiles.yml`, `terraform/main.tf` |
| **OWASP A03** — Injection / **`CWE-89`**, **`CWE-78`** & **`CWE-1236`** | 100% **parameterized SQL** (`?` placeholders across SQLite WAL serving/audit), **CWE-1236** CSV formula-injection neutralization (`sanitize_csv_value()`, optional Rust `portfolio_fast_core`), and **CWE-78** hardened PowerShell deployment (`Set-StrictMode`, `[ValidatePattern]`, `-DryRun`). | `src/enterprise_platform/lakehouse.py`, `security.py`, `scripts/deploy_platform.ps1` |
| **OWASP A05** — Security Misconfiguration | Rootless OCI container (`Containerfile` with `USER appuser`, `--read-only`, `--cap-drop ALL`, `no-new-privileges`), hardened local `compose.yaml` bound to `127.0.0.1`, Airflow DAG (`catchup=False`, `max_active_runs=1`), and strict `CWE-20` configuration validation. | `Containerfile`, `compose.yaml`, `dags/enterprise_platform_dag.py`, `config.py` |
| **OWASP A08** — Software & Data Integrity Failures | **Atomic Parquet** writes (`.parquet.tmp` staging + PyArrow readback verification + `os.replace`) serialized by cross-platform **OS file locks** (`msvcrt`/`fcntl` + thread locks), deterministic UTC deduplication, `DECIMAL(14,2)` financial guards, and Silver-to-Gold reconciliation (`<= 0.01`). | `src/enterprise_platform/lakehouse.py`, `tests/test_enterprise_platform.py` |
| **OWASP A09** — Security Logging & Monitoring Failures | Immutable **WORM triggers** on `platform_runs` blocking `UPDATE`/`DELETE`, **SLO/SLA** latency (`p50`/`p95`/`p99`) and DLQ error-rate tracking, structured logging, and FinOps cost observability. | `src/enterprise_platform/governance_obs.py`, `logger.py` |

---

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../rust_core/README.md) (a zero-dependency Rust `cdylib` exposed in-process via `ctypes` C-ABI) for PII pseudonymization and CSV report sanitization:

- **Accelerated modules & primitives in `src/enterprise_platform/`:**
  - `src/enterprise_platform/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_pii`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/enterprise_platform/ingestion.py` (SHA-256 `customer_id_hash`) and `src/enterprise_platform/governance_obs.py` (OWASP `CWE-1236` CSV export sanitization).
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
  *(On macOS copy `libportfolio_fast_core.dylib`.)*
- **Automatic pure-Python fallback & runtime verification:** When the native binary is absent (e.g., rootless OCI containers or CI without a Rust toolchain), execution seamlessly falls back to pure Python (`hashlib` + `CWE-1236` checks) with zero external build requirements. Active status is reported automatically in `--json-summary` (`rust_acceleration`) and via:
  ```powershell
  python -c "from enterprise_platform.security import rust_acceleration_status; print(rust_acceleration_status())"
  enterprise-platform --batch-rows 120 --stream-events 80 --role analyst --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Native vs. Portable Coverage in this Repository:** This Senior Capstone includes **native AWS Terraform IaC** (`terraform/main.tf`, `terraform/variables.tf`, `terraform/outputs.tf` — KMS-encrypted S3 Medallion bucket, 4 public access blocks, TLS-only policy, and least-privilege IAM policy scoped to `bronze/*`, `silver/*`, `gold/*`), a hardened deployment script (`scripts/deploy_platform.ps1`), **portable Airflow 2.10+ orchestration** (`dags/enterprise_platform_dag.py`), **portable dbt 1.11+ marts** (`dbt/profiles.yml` with `sslmode: verify-full` in `prod` and `dbt/models/marts/mart_platform_kpis.sql`), and a rootless OCI container (`Containerfile`). The Airflow DAG, dbt project, and container run seamlessly across **AWS (MWAA/EKS + RDS/Redshift)**, **Microsoft Azure (AKS/Managed Airflow + ADLS Gen2 + PostgreSQL Flexible/Synapse)**, and **GCP (Cloud Composer/GKE + GCS + Cloud SQL/BigQuery)**.

### Multi-Cloud Service Mapping

| Capability | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Repo Support |
| :--- | :--- | :--- | :--- | :--- |
| **Lakehouse Storage (Bronze/Silver/Gold)** | Amazon S3 (`terraform/main.tf`, SSE-KMS + versioning + TLS-only) | Azure ADLS Gen2 (HNS + CMK via Key Vault + private access) | Google Cloud Storage (`uniform_bucket_level_access` + CMEK + `public_access_prevention`) | **Native** on AWS (`terraform/`) · **Portable** on Azure/GCP |
| **Streaming & Orchestration (Airflow/K8s)** | Amazon MSK + Amazon MWAA / Airflow on EKS | Azure Event Hubs (Kafka endpoint) + Managed Airflow (Fabric/AKS) | Managed Service for Apache Kafka (or Pub/Sub) + Cloud Composer / GKE | **Native multi-cloud** (`dags/enterprise_platform_dag.py`, `compose.yaml`) |
| **Warehouse & dbt Modeling** | Amazon RDS/Aurora PostgreSQL (`sslmode=verify-full`) or Amazon Redshift | Azure Database for PostgreSQL Flexible Server / Synapse / Azure Databricks | Cloud SQL for PostgreSQL (`sslmode=verify-full`) / BigQuery | **Native multi-cloud** (`dbt/profiles.yml`, `dbt/models/marts/`) |
| **Governance, RBAC, IAM/OIDC & Secrets** | IAM OIDC (`var.platform_role_arn`) + KMS CMK + Secrets Manager + Lake Formation | Entra ID Managed Identity + Key Vault + Microsoft Purview / Unity Catalog | Workload Identity Federation / ADC + Cloud KMS + Secret Manager + Dataplex | **Native** on AWS (`terraform/main.tf`) · **Portable** on Azure/GCP |
| **IaC, SLO Observability & FinOps** | Terraform + CloudWatch Metrics/Alarms + Cost Explorer + WORM Audit | Terraform + Azure Monitor + Cost Management + WORM Audit | Terraform + Cloud Monitoring + Cloud Billing Export + WORM Audit | **Native** (`scripts/deploy_platform.ps1`, `governance_obs.py`) |

### AWS Integration

**Native in repo:** `terraform/main.tf` (KMS-encrypted S3 with annual rotation, public access block, `DenyInsecureTransport`, `aws_iam_policy.lakehouse_least_privilege`), `scripts/deploy_platform.ps1`, `dags/enterprise_platform_dag.py`, and `dbt/profiles.yml`.

1. **Federated OIDC / AWS SSO login & Terraform Lakehouse provisioning:**
   ```powershell
   aws sso login --profile platform-prod
   $env:AWS_PROFILE = "platform-prod"
   $env:CLOUD_REGION = "us-east-1"
   aws sts get-caller-identity   # Verify <AWS_ACCOUNT_ID>

   # Pre-flight validation, staging dry-run, and change-ticket-gated prod apply
   enterprise-platform --validate-platform --json-summary
   .\scripts\deploy_platform.ps1 -Environment staging -Action plan -DryRun
   .\scripts\deploy_platform.ps1 -Environment prod -Action apply -ApprovalTicket CHG-202615
   ```
   Supply `-var="platform_role_arn=arn:aws:iam::<AWS_ACCOUNT_ID>:role/enterprise-platform-runner"` (defined in `terraform/variables.tf`) to bind `DenyInsecureTransport` and Medallion least-privilege permissions to your production IAM role.
2. **Publish Airflow DAG to Amazon MWAA & build dbt marts against RDS/Aurora PostgreSQL:**
   ```powershell
   aws s3 cp dags/enterprise_platform_dag.py "s3://<mwaa-dags-bucket>/dags/enterprise_platform_dag.py" --sse aws:kms

   # Inject credentials from AWS Secrets Manager and run dbt build (TLS verify-full)
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<rds-platform-prod>.<region>.rds.amazonaws.com"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = aws secretsmanager get-secret-value --secret-id "platform15/prod/postgres" --query SecretString --output text
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Microsoft Azure Integration

**Native (Airflow DAG + dbt + OCI Container) + Portable (ADLS Gen2 + Event Hubs + AKS/Managed Airflow + PostgreSQL Flexible Server):**

1. **Entra ID login & provision ADLS Gen2 (HNS) + Azure Key Vault (RBAC, zero shared keys):**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-enterprise-platform-15 --location eastus2
   az storage account create --name stplatform15prod --resource-group rg-enterprise-platform-15 `
     --location eastus2 --sku Standard_GRS --kind StorageV2 --hns true `
     --min-tls-version TLS1_2 --allow-blob-public-access false --allow-shared-key-access false
   az storage fs create --name lakehouse --account-name stplatform15prod --auth-mode login
   az keyvault create --name "<kv-platform15-prod>" --resource-group rg-enterprise-platform-15 --location eastus2 --enable-rbac-authorization true
   ```
2. **Build rootless image in ACR, deploy Airflow DAG, and run dbt on PostgreSQL Flexible Server:**
   ```powershell
   az acr build --registry "<acr_platform15>" --image enterprise-data-platform:1.0.0 --file Containerfile .

   # Publish dags/enterprise_platform_dag.py to Azure Managed Airflow / AKS and run dbt build
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<pg-platform15-prod>.postgres.database.azure.com"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = az keyvault secret show --vault-name "<kv-platform15-prod>" --name "postgres-password" --query value -o tsv
   dbt build --project-dir dbt --profiles-dir dbt
   ```
   Govern Medallion Parquet zones in `abfss://lakehouse@stplatform15prod.dfs.core.windows.net/{bronze,silver,gold}/` with **Microsoft Purview** or **Azure Databricks Unity Catalog**.

### Google Cloud Platform (GCP) Integration

**Native (Airflow DAG + dbt + OCI Container) + Portable (GCS + Cloud Composer + Cloud SQL/BigQuery + Secret Manager):**

1. **Authenticate via ADC / Workload Identity Federation & provision hardened GCS Lakehouse:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   gcloud storage buckets create "gs://enterprise-platform-lakehouse-15-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention
   gcloud storage buckets update "gs://enterprise-platform-lakehouse-15-<GCP_PROJECT_ID>" --versioning
   ```
2. **Import DAG into Cloud Composer (Airflow 2.x) & run dbt against Cloud SQL for PostgreSQL:**
   ```powershell
   gcloud composer environments storage dags import `
     --environment "composer-platform-15-prod" `
     --location us-central1 `
     --source dags/enterprise_platform_dag.py

   # Retrieve password from Google Secret Manager and execute dbt build (sslmode=verify-full)
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<cloudsql-private-ip>"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = gcloud secrets versions access latest --secret="platform15-postgres-password" --project="<GCP_PROJECT_ID>"
   dbt build --project-dir dbt --profiles-dir dbt
   ```
   Optionally mount the GCS Medallion zones into **BigQuery BigLake** and **Dataplex** for serverless analytics and unified governance.

### Fail-Closed Policy & Reference Architecture

- **Fail-closed cloud mode:** When `EXECUTION_MODE=cloud`, the `enterprise-platform` CLI blocks silent local simulation so production workloads execute strictly on managed cloud engines.
- **Architecture reference:** See [docs/ENTERPRISE_PLATFORM_ARCHITECTURE.md](docs/ENTERPRISE_PLATFORM_ARCHITECTURE.md) for end-to-end design decisions, SLOs, FinOps, and Silver-to-Gold financial reconciliation.
