# 10. DataOps & Orchestration (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** [Español](README.md) | **English**

End-to-end data pipeline automation following **DataOps** principles: declarative orchestration with **Apache Airflow**, **dbt-postgres** transformations and quality tests, hardened **Docker/Podman Compose** deployment, **GitHub Actions** CI/CD quality gates, externalized secret management, and full observability for SLAs, retries, timeouts, and idempotent backfills.

---

## Architecture Pattern

**Declarative DAG-Driven DataOps & Orchestration (Apache Airflow + dbt ELT + GitHub Actions CI/CD + Quality Gates + Idempotent Backfill)**

```mermaid
flowchart LR
    CI["GitHub Actions CI/CD\n(compileall · --validate-dataops · OWASP pytest · Backfill Smoke)"] --> DAG["Apache Airflow DAGs\n(0 6 * * * · catchup=False · retries · SLA)"]
    DAG --> T1["extract_orders_batch"]
    T1 --> T2["validate_and_quarantine\n(SHA-256 PII · Rust CWE-1236)"]
    T2 -->|Invalid| Q["Sanitized Quarantine CSV\n(CWE-1236)"]
    T2 -->|Valid| T3["load_staging_postgres\n(delete+insert per logical_date)"]
    T3 --> T4["dbt_run_models\n(stg → int → mart_daily_sales)"]
    T4 --> T5["dbt_test_quality\n(Schema + Singular Tests)"]
    T5 --> T6["publish_ops_metrics_and_alerts\n(dag_run_audit · task_run_audit · sla_alerts)"]
```

### Why This Architecture? (Architectural Decisions & Trade-Offs)

| Architectural Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Declarative Airflow (`TaskGroup` + `catchup=False` + `retries`)** | Stateless chained cron jobs | Isolates task failures (`UPSTREAM_FAILED`), applies exponential backoff, enforces `execution_timeout`, and tracks per-run SLAs. |
| **Parameterized Backfill (`delete+insert` per `logical_date`)** | Full historical reload or non-idempotent appends | Reprocesses arbitrary date ranges (`retail_backfill_dag`) with zero duplicate sales. |
| **Automated Quality Gates (`dbt test` + PR CI/CD)** | Deploying DAGs/SQL unchecked | Blocks DAG cycles, secret leaks, `NaN`/`Inf` corruption, and business regressions before production. |
| **Local DAG Engine (`dag_engine.py`) + Rust `portfolio_fast_core`** | Requiring live Airflow/Docker for every unit test | Validates Kahn topological sort, timeouts, retries, and SLAs in seconds with optional Rust acceleration (`SHA-256` / `CWE-1236`). |

---

## Project Structure

```text
10-dataops-orchestration/
├── README.md / README.en.md
├── .github/workflows/dataops-ci.yml
├── .env.example · compose.yaml · Containerfile · Containerfile.airflow · pyproject.toml
├── dags/                    # retail_dataops_daily_dag.py, retail_backfill_dag.py
├── dbt/                     # dbt_project.yml, profiles.yml, models/, tests/
├── docs/                    # OPERATIONAL_RUNBOOK.md
├── scripts/                 # deploy_dataops.ps1 (CWE-78)
├── sql/                     # 01_dataops_schema.sql, 02_dataops_monitoring.sql
├── src/dataops_orchestration/ # config, logger, security, dag_engine, tasks, dataops_validator, pipeline
└── tests/                   # 50 tests: topological DAG, retries, timeouts, SLA, backfill & OWASP
```

---

## Key Deliverables

- **Apache Airflow DAGs (`dags/`):**
  - `dags/retail_dataops_daily_dag.py`: modular daily DAG with `TaskGroup`, explicit `>>` dependencies, `catchup=False`, exponential-backoff `retries=3`, `execution_timeout`, `sla`, `on_failure_callback`, and zero top-level DB/HTTP calls.
  - `dags/retail_backfill_dag.py`: manual-trigger parameterized backfill DAG (`schedule=None`, strict `YYYY-MM-DD` `Param` validation).
- **Local DAG Engine & CLI (`src/dataops_orchestration/`):**
  - `dag_engine.py`: Kahn topological sort, cycle detection, exponential retries, per-task timeout enforcement (`TaskTimeoutError`), `UPSTREAM_FAILED` propagation, and SLA evaluation.
  - `tasks.py`: extraction, strict quality validation (`NaN`/`Inf` rejection), deduplication, deterministic SHA-256 PII pseudonymization, `CWE-1236` quarantine export (Rust-accelerated via `portfolio_fast_core` when installed, with automatic pure-Python fallback), idempotent per-date staging loads, dbt-parity marts, and automated quality gates.
  - `dataops_validator.py`: 12-control static/security validator for Airflow DAGs, dbt, Compose, GitHub Actions, SQL, rootless `Containerfile`, PowerShell scripts, and secret hygiene.
- **dbt-postgres Project (`dbt/`):** `env_var()`-only `profiles.yml`, `stg_orders`, `int_orders_enriched`, incremental `delete+insert` `mart_daily_sales`, schema tests, and singular test `assert_positive_daily_revenue.sql`.
- **Hardened Compose & CI/CD (`compose.yaml`, `Containerfile`, `.github/workflows/dataops-ci.yml`):** localhost-bound services (`127.0.0.1`), `no-new-privileges:true`, `cap_drop: [ALL]`, rootless `USER appuser`, and least-privilege `permissions: contents: read` GitHub Actions workflow.
- **Operational Runbook (`docs/OPERATIONAL_RUNBOOK.md`) & Monitoring SQL (`sql/02_dataops_monitoring.sql`).**

---

## Rust Integration & Native Acceleration

This project integrates the shared **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md)) in `src/dataops_orchestration/security.py`—a zero-dependency native `cdylib` loaded in-process via `ctypes`—to accelerate multi-threaded `SHA-256` PII hashing and `CWE-1236` quarantine CSV sanitization inside `src/dataops_orchestration/tasks.py`.

| Consumer Module | Rust Functions (`portfolio_fast_core`) | Pipeline Usage | Automatic Fallback |
| :--- | :--- | :--- | :--- |
| `src/dataops_orchestration/security.py` (called by `tasks.py`) | `hash_pii_email_rs`, `hash_pii_batch` | `hash_pii_email()` and `hash_pii_emails_batch()` for parallel `SHA-256` pseudonymization during `validate_and_quarantine` | Pure Python (`hashlib.sha256` over `strip().lower()`) on `ImportError` / `OSError` |
| `src/dataops_orchestration/security.py` (called by `tasks.py`) | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` and `sanitize_csv_values_batch()` for `OWASP CWE-1236` quarantine CSV exports | Zero-dependency pure Python (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Runtime Status Inspection (`rust_acceleration_status()`)

`src/dataops_orchestration/security.py` exposes `rust_acceleration_status()` (returning `{"portfolio_fast_core": True|False}`), and `src/dataops_orchestration/pipeline.py` automatically includes the `rust_acceleration` field in `dataops-orchestrator --json-summary`:

```python
from dataops_orchestration.security import rust_acceleration_status
print(rust_acceleration_status())  # {"portfolio_fast_core": True} when the Rust binary is active
```

### Optional Build & Install

When the native binary is absent, the pipeline transparently falls back to zero-dependency pure Python with verified parity. To enable native Rust acceleration:

```powershell
# 1. Build the shared Rust crate in release mode (from 10-dataops-orchestration root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build commands and `cargo test` instructions.

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Audit Airflow DAGs, dbt, Compose, GitHub Actions, and OWASP controls (12 checks)
dataops-orchestrator --validate-dataops

# 2. Trigger a single logical-date DAG run on demand
dataops-orchestrator --date 2025-03-01 --json-summary

# 3. Run an idempotent multi-day backfill
dataops-orchestrator --start-date 2025-03-01 --end-date 2025-03-03 --json-summary

# 4. Run full functional and OWASP security test suite
pytest -q
```

---

## Cloud Deployment & Data Loading (Multi-Cloud: AWS MWAA, Microsoft Azure Managed Airflow / AKS & GCP Cloud Composer)

> **Native vs. Portable Coverage:** This repository ships **built-in deployment automation** for hardened local Compose (`compose.yaml`, `Containerfile.airflow`), **AWS MWAA** (`.\scripts\deploy_dataops.ps1 -Target aws-mwaa`), and **GCP Cloud Composer** (`.\scripts\deploy_dataops.ps1 -Target gcp-composer`), along with `dbt/profiles.yml` and `sql/01_postgres_schema.sql` ready for **AWS RDS PostgreSQL**, **Azure Database for PostgreSQL**, and **GCP Cloud SQL** with `POSTGRES_SSLMODE=require`. On **Microsoft Azure**, the exact same DAGs (`dags/`), `src/dataops_orchestration/` package, and `dbt/` project deploy cleanly to **Azure Data Factory Managed Airflow** (or **AKS** Airflow built from `Containerfile.airflow`) backed by ADLS Gen2 and Azure Key Vault.

### Multi-Cloud Service Mapping Table

| Layer / Capability | Amazon Web Services (AWS — **Native `deploy_dataops.ps1`**) | Microsoft Azure (**Portable Managed Airflow / AKS**) | Google Cloud Platform (GCP — **Native `deploy_dataops.ps1`**) |
| :--- | :--- | :--- | :--- |
| **DAGs, `dbt/` & Source Storage** | Amazon S3 (`s3://<MWAA_BUCKET>/dags/`, `dags/dbt/`, `data/`) with SSE AES256 | ADLS Gen2 (`abfss://airflow@<STORAGE_ACCOUNT>.dfs.core.windows.net/`) or direct Git Sync | Google Cloud Storage (`gs://<COMPOSER_BUCKET>/dags/`, `data/dbt/`) with PAP + UBLA |
| **Managed Airflow Orchestrator** | **Amazon MWAA** (Managed Workflows for Apache Airflow) | **Azure Data Factory Managed Airflow** or **Apache Airflow on AKS** (Helm + `Containerfile.airflow`) | **Google Cloud Composer** (managed Airflow 2.x) |
| **Database / ELT Target** | **Amazon RDS for PostgreSQL** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` | **Azure Database for PostgreSQL Flexible Server** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` | **Google Cloud SQL for PostgreSQL** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` |
| **Secrets & IAM Auth** | IAM Execution Role + OIDC (GitHub Actions) + **AWS Secrets Manager** (`secrets.backend`) | Microsoft Entra ID Managed Identity + OIDC + **Azure Key Vault** (`AzureKeyVaultBackend`) | ADC / Workload Identity Federation + **GCP Secret Manager** (`CloudSecretManagerBackend`) |
| **Monitoring, SLAs & Alerts** | `sql/02_dataops_monitoring.sql` + Amazon CloudWatch Logs/Metrics + SNS | `sql/02_dataops_monitoring.sql` + Azure Monitor / Log Analytics + Action Groups | `sql/02_dataops_monitoring.sql` + Cloud Logging / Cloud Monitoring + Alerting |

### Local Docker / Podman Compose Stack (Hardened Airflow + PostgreSQL)

```powershell
Copy-Item .env.example .env
# Populate real credentials in .env (never commit .env to Git)
.\scripts\deploy_dataops.ps1 -Target local-compose -ContainerCli podman
```

Airflow Webserver binds strictly to `http://127.0.0.1:8080` and PostgreSQL to `127.0.0.1:5432`.

---

### AWS Integration

**Built-in repo support via `scripts/deploy_dataops.ps1 -Target aws-mwaa`** (syncs `dags/`, `src/dataops_orchestration/`, and `dbt/` with `--sse AES256`) + **Amazon RDS for PostgreSQL** + **AWS Secrets Manager**.

1. **Authenticate via IAM / AWS SSO (or GitHub Actions OIDC in `.github/workflows/dataops-ci.yml`, zero static `AKIA...` keys) and run DataOps validation:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   dataops-orchestrator --validate-dataops
   ```

2. **Initialize the operational/analytical schema in Amazon RDS PostgreSQL and store credentials in AWS Secrets Manager:**

   ```powershell
   # Initialize raw, staging, marts, and ops schemas over mandatory TLS
   psql "host=<RDS_ENDPOINT> port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql

   # Store credentials in AWS Secrets Manager (consumed by MWAA secrets.backend)
   aws secretsmanager create-secret --name "airflow/variables/postgres_password" `
     --secret-string "<STRONG_POSTGRES_PASSWORD>" --region <AWS_REGION>
   ```

3. **Sync DAGs (`dags/`), Python package (`src/dataops_orchestration/`), and `dbt/` project to the MWAA S3 bucket using the `CWE-78`-validated script:**

   ```powershell
   .\scripts\deploy_dataops.ps1 -Target aws-mwaa -MwaaBucket "<MWAA_BUCKET>" -AwsRegion "<AWS_REGION>"
   aws s3 sync data/source/ "s3://<MWAA_BUCKET>/data/source/" --sse AES256 --region <AWS_REGION>
   ```

4. **Run & monitor:** configure `POSTGRES_HOST=<RDS_ENDPOINT>`, `POSTGRES_SSLMODE=require`, and `DBT_TARGET=prod` in MWAA, trigger `retail_dataops_daily` or `retail_dataops_backfill` from the Airflow UI/CLI, and track SLAs using `sql/02_dataops_monitoring.sql` + `docs/OPERATIONAL_RUNBOOK.md`.

---

### Microsoft Azure Integration

**Portable deployment** on **Azure Data Factory Managed Airflow** (or **AKS** using `Containerfile.airflow`) + **ADLS Gen2** + **Azure Database for PostgreSQL Flexible Server** + **Azure Key Vault**.

1. **Authenticate via Microsoft Entra ID (`az login` / Managed Identity) and provision ADLS Gen2 + Azure Key Vault:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "airflow" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az keyvault create --name "<KEYVAULT_NAME>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --enable-rbac-authorization true
   az keyvault secret set --vault-name "<KEYVAULT_NAME>" --name "airflow-variables-postgres-password" --value "<STRONG_POSTGRES_PASSWORD>"
   ```

2. **Upload `dags/`, `src/dataops_orchestration/`, `dbt/`, and `data/source/` to ADLS Gen2 (or configure direct Git Sync in Managed Airflow):**

   ```powershell
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "dags" --destination-path "dags" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "src/dataops_orchestration" --destination-path "dags/dataops_orchestration" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "dbt" --destination-path "dags/dbt" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "data/source" --destination-path "data/source" --recursive --auth-mode login
   ```

3. **Initialize Azure Database for PostgreSQL Flexible Server and target `dbt/profiles.yml` (`target: prod`):**

   ```powershell
   psql "host=<PG_SERVER>.postgres.database.azure.com port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql
   ```

4. **Execution & secrets:** enable `airflow.providers.microsoft.azure.secrets.key_vault.AzureKeyVaultBackend` using Managed Identity (on ADF Managed Airflow or AKS with `Containerfile.airflow`), enforce `POSTGRES_SSLMODE=require`, and monitor DAG/SLA health via `sql/02_dataops_monitoring.sql` and **Azure Monitor**.

---

### Google Cloud Platform (GCP) Integration

**Built-in repo support via `scripts/deploy_dataops.ps1 -Target gcp-composer`** (syncs `dags/`, `src/dataops_orchestration/`, and `dbt/` via OAuth/ADC to GCS) + **Cloud SQL for PostgreSQL** + **GCP Secret Manager**.

1. **Authenticate via ADC / Workload Identity Federation and run pre-deploy validation:**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   dataops-orchestrator --validate-dataops
   ```

2. **Store secrets in GCP Secret Manager and initialize Cloud SQL for PostgreSQL:**

   ```powershell
   gcloud services enable secretmanager.googleapis.com sqladmin.googleapis.com composer.googleapis.com --project="<PROJECT_ID>"
   printf "<STRONG_POSTGRES_PASSWORD>" | gcloud secrets create airflow-variables-postgres-password --data-file=- --project="<PROJECT_ID>"

   # Initialize raw, staging, marts, and ops schemas (via Cloud SQL Auth Proxy or private IP TLS)
   psql "host=<CLOUD_SQL_HOST> port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql
   ```

3. **Deploy DAGs, Python package, and `dbt/` models to the Cloud Composer bucket with the hardened script (`CWE-78`):**

   ```powershell
   .\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket "<COMPOSER_BUCKET>"
   gcloud storage cp data/source/*.csv "gs://<COMPOSER_BUCKET>/data/source/"
   ```

4. **Trigger & monitor DAGs in Cloud Composer:**

   ```powershell
   gcloud composer environments run "<COMPOSER_ENV>" --location "<GCP_REGION>" dags trigger -- retail_dataops_daily
   # Parameterized idempotent backfill:
   gcloud composer environments run "<COMPOSER_ENV>" --location "<GCP_REGION>" dags trigger -- retail_dataops_backfill --conf '{"start_date":"2025-03-01","end_date":"2025-03-03"}'
   ```

   Track run audit logs, task durations, and SLA breaches via `sql/02_dataops_monitoring.sql`, **Cloud Monitoring**, and `docs/OPERATIONAL_RUNBOOK.md`.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
