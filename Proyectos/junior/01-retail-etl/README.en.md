# 01. Retail Sales ETL Pipeline

> **Language:** [Español](README.md) | **English**

Modular, idempotent ETL pipeline that ingests one or more retail sales CSV files, enforces data quality rules, exports invalid rows to a sanitized quarantine CSV, and loads clean records into **PostgreSQL** with execution audit metrics. Hardened to **OWASP** standards and compatible with both **Podman** and **Docker**.

## Architecture Pattern

- **Pattern:** **Classic Batch ETL (Extract → Transform → Load)** with modular separation of concerns, **Dead-Letter Quarantine**, and **Idempotent UPSERT** loading.
- **Why this pattern:** best suited for small-to-medium CSV batches requiring strict pre-load schema/quality validation, zero-duplicate re-runs, and auditability (`retail.etl_runs`).

## Architecture & Data Flow

```mermaid
flowchart LR
    A["CSV(s) in data/raw/"] --> B["Extract (extract.py)"]
    B --> C["Transform & Quality (transform.py)"]
    C -->|"Valid + deduplicated rows"| D["Idempotent UPSERT (load.py)"]
    C -->|"Invalid rows + rejection_reason"| E["Sanitized Quarantine CSV (data/quarantine/)"]
    D --> F[("PostgreSQL: retail.sales")]
    D --> G[("PostgreSQL: retail.etl_runs")]
    F --> H["Analytical Queries (sql/02_analytics_queries.sql)"]
```

## Project Structure

```text
01-retail-etl/
├── README.md / README.en.md
├── .env.example
├── Containerfile
├── docker-compose.yml
├── pyproject.toml / requirements.txt
├── sql/
│   ├── 01_schema.sql
│   └── 02_analytics_queries.sql
├── src/retail_etl/
│   ├── config.py · logger.py
│   ├── extract.py · transform.py · load.py · pipeline.py
└── tests/
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Layered ETL (`extract` → `transform` → `load`)** | Single monolithic script | Enables isolated unit testing (`--dry-run` without DB) and reusable quality gates in CI/CD. |
| **Traceable Quarantine (`quarantine_<run_id>.csv`)** | Fail whole batch or silently drop | Prevents single bad rows from blocking sales loads while preserving auditable `rejection_reason` logs with `CWE-1236` sanitization. |
| **`UPSERT` on `transaction_id` + `retail.etl_runs`** | Append-only or `TRUNCATE + LOAD` | Guarantees zero-duplicate retries and backfills while preserving full run lineage. |
| **Optional Rust Acceleration (`portfolio_fast_core`)** | Pure-Python CSV sanitization only | Accelerates high-volume `CWE-1236` sanitization natively with a transparent pure-Python fallback. |

## Data Quality & Security Controls (OWASP)

- **Header normalization & structural validation:** converts headers to `snake_case`, reads UTF-8 BOM safely, rejects duplicate normalized columns and missing required columns.
- **Validation & Quarantine:** checks mandatory fields, `VARCHAR` length limits, ISO dates, `quantity > 0`, `unit_price > 0`, and `0 <= discount_pct <= 100`. Invalid records are written to `data/quarantine/quarantine_<run_id>.csv` with **CSV Formula Injection** protection (`CWE-1236`).
- **Idempotency:** deduplicates by `transaction_id` within batches and loads via `INSERT ... ON CONFLICT (transaction_id) DO UPDATE`.
- **Secrets & Transport (`OWASP A02`):** zero hardcoded passwords, `field(repr=False)`, `psycopg.conninfo.make_conninfo(...)`, `POSTGRES_SSLMODE`, and `connect_timeout`.
- **Container Hardening (`OWASP A05`):** non-root `appuser` (UID `10001`) in `Containerfile`, loopback `127.0.0.1` binding and `no-new-privileges:true` in `docker-compose.yml`.

## Rust Integration & Native Acceleration

This project natively integrates the shared **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md))—a zero-dependency `cdylib` exposed in-process via `ctypes`—to accelerate OWASP `CWE-1236` CSV Formula Injection sanitization during quarantine exports.

| Consumer Module | Rust Functions (`portfolio_fast_core`) | Pipeline Usage | Automatic Fallback |
| :--- | :--- | :--- | :--- |
| `src/retail_etl/transform.py` | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` (single cell) and `save_quarantine()` (column-level batch sanitization preserving pure negative numbers) | Zero-dependency pure-Python implementation (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) when the native binary is absent |

### Optional Build & Install

When `portfolio_fast_core` is not installed, `src/retail_etl/transform.py` transparently falls back to pure Python with identical `CWE-1236` behavior. To enable native Rust acceleration:

```powershell
# 1. Build the shared Rust crate in release mode (from 01-retail-etl root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build commands and `cargo test` instructions.

## Prerequisites

- Python 3.10+
- **Podman** (`podman compose` / `podman run`) or **Docker** (`docker compose`) for PostgreSQL

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

### Run validation without database (`--dry-run`)

```powershell
retail-etl --dry-run
```

### Run full pipeline against PostgreSQL (Podman or Docker)

```powershell
podman compose up -d          # or: docker compose up -d
retail-etl
```

> **Local port tip:** if a native PostgreSQL service already occupies `localhost:5432`, set `POSTGRES_PORT=5433` in `.env` before running `podman compose` / `docker compose`.

## Cloud Deployment & Data Loading (Multi-Cloud Guide: AWS, Azure & GCP)

This pipeline has **native support for managed PostgreSQL** (`psycopg` with `POSTGRES_SSLMODE`, `POSTGRES_SSLROOTCERT`, and automatic `/cloudsql/...` Unix socket detection in `src/retail_etl/config.py`), so the exact same `retail-etl` CLI and hardened non-root container (`Containerfile`) run natively against **AWS RDS for PostgreSQL**, **Azure Database for PostgreSQL**, and **GCP Cloud SQL for PostgreSQL**.

> **Repository Support Model:**
> - **Native (PostgreSQL + `Containerfile`):** AWS RDS, Azure Database for PostgreSQL, and GCP Cloud SQL (including automatic Cloud SQL Auth Proxy `/cloudsql/...` handling).
> - **Portable Storage/Orchestration Integration:** sync incoming CSV batches from S3 / ADLS Gen2 / Cloud Storage into `data/raw/` before executing `retail-etl`.

### Multi-Cloud Service Mapping Table

| Pipeline Layer | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **CSV Storage & Quarantine** | Amazon S3 (`s3://<BUCKET>/raw/` & `quarantine/`) | ADLS Gen2 (`datalake/raw/` & `quarantine/`) | Cloud Storage (`gs://<BUCKET>/raw/` & `quarantine/`) |
| **Compute & Orchestration** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Target Database** | Amazon RDS for PostgreSQL (native) | Azure Database for PostgreSQL Flexible Server (native) | Cloud SQL for PostgreSQL (native + Auth Proxy) |
| **Secrets & IAM Auth** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observability & Audit** | CloudWatch Logs + `retail.etl_runs` table | Azure Monitor / Log Analytics + `retail.etl_runs` | Cloud Logging + `retail.etl_runs` table |

### Shared TLS Environment Variables (All 3 Clouds)

```env
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=retail_db
POSTGRES_USER=retail_etl_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
# Optional when a provider CA root bundle is required:
# POSTGRES_SSLROOTCERT=/path/to/ca-bundle.pem
POSTGRES_CONNECT_TIMEOUT=15
RAW_DATA_DIR=data/raw
QUARANTINE_DIR=data/quarantine
```

*(Use `POSTGRES_SSLMODE=require` if a custom CA bundle is not mounted on the runner, or provide `POSTGRES_SSLROOTCERT` for `verify-ca`/`verify-full`.)*

---

### AWS Integration

1. **IAM Role / OIDC authentication & Secrets Manager setup** (zero hardcoded passwords):

   ```bash
   aws sts get-caller-identity

   aws secretsmanager create-secret \
     --name "retail-etl/postgres-password" \
     --secret-string "<STRONG_DB_PASSWORD>" \
     --region <REGION>
   ```

2. **Push the hardened `Containerfile` image to Amazon ECR and stage CSVs in S3:**

   ```bash
   aws ecr get-login-password --region <REGION> | docker login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com
   docker build -t <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-etl:latest -f Containerfile .
   docker push <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-etl:latest

   aws s3 sync data/raw/ "s3://<BUCKET>/retail-etl/raw/" --sse AES256
   ```

3. **Initialize schema and run idempotent UPSERTs against Amazon RDS for PostgreSQL:**

   ```bash
   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id retail-etl/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_schema.sql
   retail-etl
   ```

4. **Serverless scheduled execution (ECS Fargate + EventBridge):**

   ```bash
   aws ecs run-task \
     --cluster <ECS_CLUSTER> \
     --launch-type FARGATE \
     --task-definition retail-etl-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region <REGION>
   ```

   Verify run audit and metrics with `psql ... -f sql/02_analytics_queries.sql`, and archive `data/quarantine/` to `s3://<BUCKET>/retail-etl/quarantine/`.

---

### Microsoft Azure Integration

1. **Entra ID authentication (`az login`), Key Vault secret, and Azure Container Registry (ACR):**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az keyvault secret set \
     --vault-name "<KEY_VAULT>" \
     --name "retail-etl-pg-password" \
     --value "<STRONG_DB_PASSWORD>"

   az acr build --registry "<ACR_NAME>" --image retail-etl:latest --file Containerfile .
   ```

2. **Stage CSVs in ADLS Gen2 (optional) and load into Azure Database for PostgreSQL:**

   ```bash
   az storage fs directory upload \
     --account-name "<STORAGE_ACCOUNT>" \
     --file-system datalake \
     --source "data/raw" \
     --destination-path "retail-etl/raw" \
     --auth-mode login

   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name retail-etl-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql
   retail-etl --input data/raw/sales_2025_02.csv
   ```

3. **Deploy as a scheduled Azure Container Apps Job (Managed Identity + Key Vault):**

   ```bash
   az containerapp job create \
     --name retail-etl-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 3 * * *" \
     --image "<ACR_NAME>.azurecr.io/retail-etl:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/retail-etl-pg-password,identityref:system" \
     --env-vars "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_DB=retail_db" "POSTGRES_USER=retail_etl_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass"

   az containerapp job start --name retail-etl-job --resource-group "<RESOURCE_GROUP>"
   ```

   Validate loads via `psql ... -f sql/02_analytics_queries.sql`.

---

### Google Cloud Platform (GCP) Integration

1. **ADC / Service Account auth, Secret Manager, and Artifact Registry build:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   printf '%s' "<STRONG_DB_PASSWORD>" | gcloud secrets create retail-etl-pg-password --data-file=-
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-etl:latest" .
   ```

2. **Native GCP execution (Cloud Run Job + Cloud SQL for PostgreSQL):**

   When attaching Cloud SQL via Auth Proxy (`--set-cloudsql-instances`), `DatabaseConfig` (`src/retail_etl/config.py`) automatically detects `/cloudsql/...` Unix sockets (avoiding `sslmode=require` errors over mTLS-proxied Unix sockets) and also supports `POSTGRES_SSLROOTCERT` for `verify-ca`/`verify-full` over Public/Private IP:

   ```bash
   gcloud run jobs deploy retail-etl-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-etl:latest" \
     --region="<REGION>" \
     --service-account="sa-retail-etl@<PROJECT_ID>.iam.gserviceaccount.com" \
     --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
     --set-env-vars="POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_DB=retail_db,POSTGRES_USER=retail_etl_user" \
     --set-secrets="POSTGRES_PASSWORD=retail-etl-pg-password:latest"

   gcloud run jobs execute retail-etl-job --region="<REGION>"
   ```

   *(Optional: stage raw CSVs in Cloud Storage via `gcloud storage cp data/raw/*.csv gs://<BUCKET>/retail-etl/raw/`.)*

3. **Direct CLI / Container run & verification (works against any managed PostgreSQL):**

   ```powershell
   # Optional: retail-etl also applies sql/01_schema.sql idempotently
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql

   # Load all CSVs from data/raw/ or a single batch idempotently (UPSERT)
   retail-etl
   retail-etl --input data/raw/sales_2025_02.csv

   # Hardened non-root container (Containerfile)
   podman build -t retail-etl:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-etl:latest

   # Verify run audit (retail.etl_runs) and analytical queries
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/02_analytics_queries.sql
   ```

### Run analytical queries

```powershell
Get-Content sql/02_analytics_queries.sql | podman exec -i retail_etl_postgres psql -U retail_user -d retail_db
```

### Run tests (unit, integration & OWASP security suite)

```powershell
pytest -v
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
