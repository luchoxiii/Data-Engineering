# 04. Retail Data Warehouse (Star Schema)

> **Language:** [Español](README.md) | **English**

Analytical retail Data Warehouse modeled as a **Star Schema** with surrogate keys (`*_sk`), watermark-driven incremental loads (`etl_watermarks`), SHA-256 PII pseudonymization, **Power BI**-ready views, **OWASP** hardening, and **Podman / Docker** support.

## Architecture Pattern

- **Pattern:** **Dimensional Data Warehouse — Kimball Star Schema** with surrogate keys (`*_sk`), **Watermark-driven Incremental Loads**, and a semantic BI view layer (`vw_sales_bi`).
- **Why this pattern:** optimizes OLAP analytical queries (single-hop star joins, fast aggregations, Power BI metrics) over normalized OLTP schemas while enforcing referential integrity and incremental throughput.

## Dimensional Model (ER Diagram)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : date_sk
    DIM_PRODUCT ||--o{ FACT_SALES : product_sk
    DIM_CUSTOMER ||--o{ FACT_SALES : customer_sk
    DIM_STORE ||--o{ FACT_SALES : store_sk

    DIM_DATE {
        int date_sk PK
        date full_date
        int year
        int quarter
        int month
        boolean is_weekend
    }
    DIM_PRODUCT {
        int product_sk PK
        string product_id UK
        string product_name
        string category
        string brand
        decimal unit_cost
    }
    DIM_CUSTOMER {
        int customer_sk PK
        string customer_id UK
        string full_name
        string email_hash
        string segment
        string city
    }
    DIM_STORE {
        int store_sk PK
        string store_id UK
        string store_name
        string region
        string store_type
    }
    FACT_SALES {
        bigint sales_sk PK
        string sale_id UK
        int date_sk FK
        int product_sk FK
        int customer_sk FK
        int store_sk FK
        int quantity
        decimal unit_price
        decimal discount_pct
        decimal gross_amount
        decimal net_amount
        decimal cost_amount
        decimal margin_amount
        timestamp source_updated_at
    }
```

## Watermark-Driven Incremental Ingestion Flow

```mermaid
flowchart LR
    A["Operational CSVs\n(products · customers · stores · sales)"] --> B["Validation + SHA-256 PII\n(transform.py)"]
    B -->|Invalid| Q["CWE-1236 Quarantine"]
    B -->|Valid| C["Dimension UPSERTs\ndim_date · dim_product · dim_customer · dim_store"]
    C --> D["Watermark Filter\nsource_updated_at > dw.etl_watermarks"]
    D --> E["Surrogate Key Resolution (*_sk)\n+ fact_sales UPSERT"]
    E --> F["Watermark Advance\n+ BI View dw.vw_sales_bi"]
```

## Project Structure

```text
04-retail-data-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── sql/                     # 01_star_schema_postgres.sql, 02_bi_views_and_queries.sql
├── src/retail_dw/           # config, logger, transform, warehouse, pipeline
└── tests/                   # Star schema, watermark incremental loads, SHA-256 PII & OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Kimball Star Schema with Surrogate Keys (`*_sk`)** | Normalized 3NF OLTP schema for BI | Keeps BI queries to single-hop joins (`fact_sales` → `dim_*`), insulates warehouse keys from source IDs, and speeds up Power BI/DAX. |
| **Incremental Watermark (`dw.etl_watermarks`)** | Full-table `TRUNCATE + LOAD` | Processes only rows with newer `source_updated_at`, reducing load windows and cloud I/O costs. |
| **`SHA-256` Pseudonymization (`dim_customer.email_hash`)** | Plaintext customer emails in DW | Preserves GDPR privacy while still enabling distinct customer & cohort analytics for BI consumers. |
| **Dual Backend (`SQLite` / `PostgreSQL 16`)** | Cloud-only PostgreSQL | Supports instant local tests with foreign keys enabled and zero-friction production promotion. |

## OWASP Security Controls

- **A02 (Secrets, TLS & PII):** zero hardcoded passwords, `field(repr=False)`, `make_conninfo` with `sslmode`, and deterministic `SHA-256` hashing of customer emails into `dim_customer.email_hash`.
- **A03 (Injection):** static dialect-specific parameterized SQL (Bandit `B608` clean) and CSV Formula Injection sanitization (`CWE-1236`) on quarantine CSVs.
- **A04 / A05 (DoS & Container Security):** `MAX_INPUT_FILE_MB` limit, `VARCHAR` length guards, non-root `Containerfile` (`appuser`), and PostgreSQL bound to `127.0.0.1` with `no-new-privileges:true`.

## Rust Integration & Native Acceleration

This project integrates the shared native **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md))—a zero-dependency `cdylib` loaded in-process via `ctypes`—to accelerate both deterministic `SHA-256` PII email pseudonymization in `dim_customer` and OWASP `CWE-1236` CSV quarantine sanitization.

| Consumer Module | Rust Functions (`portfolio_fast_core`) | Pipeline Usage | Automatic Fallback |
| :--- | :--- | :--- | :--- |
| `src/retail_dw/transform.py` | `hash_pii_email_rs`, `hash_pii_batch` | `hash_pii_email()` (single email) and `prepare_customers()` (multi-threaded batch `SHA-256` hashing for `dim_customer.email_hash`) | Pure Python (`hashlib.sha256` over `strip().lower()` UTF-8 text) |
| `src/retail_dw/transform.py` | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` (single cell) and `save_quarantine()` (column-level batch sanitization against CSV Formula Injection) | Zero-dependency pure Python (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Optional Build & Install

When `portfolio_fast_core` is not installed, `src/retail_dw/transform.py` transparently falls back to pure Python with verified behavioral parity. To enable native Rust acceleration:

```powershell
# 1. Build the shared Rust crate in release mode (from 04-retail-data-warehouse root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build commands and `cargo test` instructions.

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# Option A: fast local SQLite mode (with foreign keys enabled)
retail-dw --show-kpis

# Option B: PostgreSQL with Podman or Docker
podman compose up -d          # or: docker compose up -d
retail-dw --backend postgres --show-kpis

# Run functional + OWASP security tests
pytest -v
```

## Power BI Integration

Connect Power BI Desktop to PostgreSQL (`localhost:5432` or your cloud host, database `retail_dw`), import `dw.vw_sales_bi` (or `dw.fact_sales` + `dw.dim_*` linked by `*_sk`), and track Net Revenue, Average Ticket, and Margin %.

## Cloud Deployment & Data Loading (Multi-Cloud Guide: AWS, Azure & GCP)

This Star Schema Data Warehouse ships with a **native PostgreSQL backend (`DB_BACKEND=postgres`)** in `src/retail_dw/config.py` (supporting `POSTGRES_SSLMODE`, `POSTGRES_SSLROOTCERT`, `statement_timeout`/`lock_timeout`, and automatic GCP `/cloudsql/...` Unix socket handling), so `sql/01_star_schema_postgres.sql`, `sql/02_bi_views_and_queries.sql`, and the hardened `Containerfile` deploy natively across **AWS RDS**, **Azure Database for PostgreSQL**, and **GCP Cloud SQL**.

> **Repository Support Model:**
> - **Native (PostgreSQL + `Containerfile`):** AWS RDS for PostgreSQL, Azure Database for PostgreSQL Flexible Server, and GCP Cloud SQL for PostgreSQL (including Auth Proxy `/cloudsql/...`).
> - **Portable Staging & BI Integration:** sync operational CSVs (`data/operational/*.csv`) from S3 / ADLS Gen2 / GCS and connect **Power BI Service**, **Amazon QuickSight**, or **Looker Studio** directly to `dw.vw_sales_bi`.

### Multi-Cloud Service Mapping Table

| Data Warehouse Layer | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Operational CSV Staging & Quarantine** | Amazon S3 (`s3://<BUCKET>/operational/`) | ADLS Gen2 (`datalake/operational/`) | Cloud Storage (`gs://<BUCKET>/operational/`) |
| **Incremental Compute & Orchestration** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Star Schema Warehouse Engine** | Amazon RDS for PostgreSQL (native) | Azure Database for PostgreSQL Flexible Server (native) | Cloud SQL for PostgreSQL (native + Auth Proxy) |
| **Secrets & IAM Auth** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observability & BI Layer** | CloudWatch Logs + `dw.etl_watermarks` + QuickSight / Power BI | Azure Monitor + `dw.etl_watermarks` + Power BI Service | Cloud Logging + `dw.etl_watermarks` + Looker Studio / Power BI |

### Shared TLS Configuration (All 3 Clouds)

```env
DB_BACKEND=postgres
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=retail_dw
POSTGRES_USER=dw_etl_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
# Optional when a custom CA bundle is required:
# POSTGRES_SSLROOTCERT=/path/to/ca-bundle.pem
POSTGRES_CONNECT_TIMEOUT=15
OPERATIONAL_DATA_DIR=data/operational
QUARANTINE_DIR=data/quarantine
```

---

### AWS Integration

1. **IAM / OIDC auth, Secrets Manager, and operational CSV staging in S3:**

   ```bash
   aws sts get-caller-identity

   aws secretsmanager create-secret \
     --name "retail-dw/postgres-password" \
     --secret-string "<STRONG_DW_PASSWORD>" \
     --region "<REGION>"

   aws s3 sync data/operational/ "s3://<BUCKET>/retail-dw/operational/" --sse AES256
   ```

2. **Push `Containerfile` to ECR and initialize the Star Schema on Amazon RDS for PostgreSQL:**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-dw:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-dw:latest"

   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export DB_BACKEND=postgres
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id retail-dw/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_star_schema_postgres.sql
   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/02_bi_views_and_queries.sql
   ```

3. **Run watermark-driven incremental loads and schedule via ECS Fargate:**

   ```bash
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis

   aws ecs run-task \
     --cluster "<ECS_CLUSTER>" \
     --launch-type FARGATE \
     --task-definition retail-dw-incremental-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region "<REGION>"
   ```

   Connect **Amazon QuickSight** or **Power BI Service** to `dw.vw_sales_bi` over TLS.

---

### Microsoft Azure Integration

1. **Entra ID auth (`az login`), Key Vault, ADLS Gen2 staging, and ACR build:**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az keyvault secret set --vault-name "<KEY_VAULT>" --name "retail-dw-pg-password" --value "<STRONG_DW_PASSWORD>"
   az acr build --registry "<ACR_NAME>" --image retail-dw:latest --file Containerfile .

   az storage fs directory upload \
     --account-name "<STORAGE_ACCOUNT>" \
     --file-system datalake \
     --source "data/operational" \
     --destination-path "retail-dw/operational" \
     --auth-mode login
   ```

2. **Initialize the Star Schema and load incrementally into Azure Database for PostgreSQL:**

   ```bash
   export DB_BACKEND=postgres
   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name retail-dw-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/01_star_schema_postgres.sql
   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/02_bi_views_and_queries.sql
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis
   ```

3. **Schedule an Azure Container Apps Job and publish to Power BI Service:**

   ```bash
   az containerapp job create \
     --name retail-dw-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 4 * * *" \
     --image "<ACR_NAME>.azurecr.io/retail-dw:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/retail-dw-pg-password,identityref:system" \
     --env-vars "DB_BACKEND=postgres" "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_PORT=5432" "POSTGRES_DB=retail_dw" "POSTGRES_USER=dw_etl_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass" \
     --args "--backend" "postgres" "--show-kpis"
   ```

   Point **Power BI Service** to `dw.vw_sales_bi` over TLS and configure Scheduled Refresh aligned with your job schedule.

---

### Google Cloud Platform (GCP) Integration

1. **ADC auth, Secret Manager, GCS staging, and Artifact Registry build:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   printf '%s' "<STRONG_DW_PASSWORD>" | gcloud secrets create retail-dw-pg-password --data-file=-
   gcloud storage cp data/operational/*.csv "gs://<BUCKET>/retail-dw/operational/"
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-dw:latest" .
   ```

2. **Native Cloud Run Job + Cloud SQL for PostgreSQL execution:**

   `PostgresConfig` (`src/retail_dw/config.py`) automatically detects the `/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>` Auth Proxy Unix socket (mTLS-secured by GCP):

   ```bash
   gcloud run jobs deploy retail-dw-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-dw:latest" \
     --region="<REGION>" \
     --service-account="sa-retail-dw@<PROJECT_ID>.iam.gserviceaccount.com" \
     --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
     --set-env-vars="DB_BACKEND=postgres,POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_PORT=5432,POSTGRES_DB=retail_dw,POSTGRES_USER=dw_etl_user" \
     --set-secrets="POSTGRES_PASSWORD=retail-dw-pg-password:latest" \
     --args="--backend,postgres,--show-kpis"

   gcloud run jobs execute retail-dw-job --region="<REGION>"
   ```

3. **Direct container execution (`Containerfile`) and BI consumption:**

   ```powershell
   podman build -t retail-dw:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-dw:latest --backend postgres --show-kpis
   ```

   Connect **Looker Studio** or **Power BI Service** to `dw.vw_sales_bi` with TLS enabled.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
