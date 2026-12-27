# 07. Advanced BigQuery Data Warehouse with dbt & Looker Studio

> **Language:** [Español](README.md) | **English**

Scalable analytical Data Warehouse targeting **Google BigQuery** and **dbt (`dbt-bigquery`)**, structured in **Raw → Staging → Intermediate → Marts** layers with a **date-partitioned, clustered incremental (`MERGE`) fact table**, dbt schema + singular + unit tests, a **Looker Studio** semantic layer, **OWASP** security hardening, and **Podman / Docker** support.

Includes both the **production `dbt/` project for BigQuery** and a **locally runnable analytical engine (`src/bq_warehouse/`)** powered by SQLite + Hive-partitioned Parquet plus a static dbt DAG/SQL/OWASP validator so every transformation, incremental merge, and quality gate runs locally at zero cloud cost.

## Architecture Pattern

- **Pattern:** **Modern Data Stack / Layered Dimensional ELT on BigQuery (`Raw → Staging → Intermediate → Marts`)** orchestrated declaratively via **dbt**, with **Partitioned & Clustered Incremental `MERGE` Facts** feeding **Looker Studio**.
- **Why this pattern:** pushes all transformations down into BigQuery's serverless columnar engine, enforces versioned lineage and automated quality gates (`dbt test`), and minimizes scanned bytes through date partition pruning (`order_date`) and clustering (`country`, `category`, `channel`).

## Architecture & DAG Lineage

```mermaid
flowchart LR
    A["CSV in Cloud Storage (gs://.../raw/)"] --> B["BigQuery raw_retail\n(raw_customers, raw_products, raw_orders)"]
    B --> C["dbt Staging (VIEW)\nstg_customers (SHA-256 PII)\nstg_products · stg_orders"]
    C --> D["dbt Intermediate (VIEW)\nint_orders_enriched"]
    D --> E["dbt Marts (TABLE / INCREMENTAL MERGE)\ndim_customers · dim_products\nfct_orders (DATE Partition + Cluster)"]
    E --> F["dbt BI Marts\nmart_daily_kpis · mart_customer_ltv"]
    F --> G["Looker Studio\n(dashboards/looker_studio_spec.md)"]
```

## Project Structure

```text
07-bigquery-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · pyproject.toml · requirements*.txt
├── dashboards/              # looker_studio_spec.md
├── dbt/                     # dbt_project.yml, profiles.yml, models/{staging,intermediate,marts}, tests/
├── scripts/                 # setup_bigquery.{ps1,sh}, cleanup_bigquery.{ps1,sh}
├── sql/                     # 01_bigquery_tables.sql, 02_looker_studio_queries.sql
├── src/bq_warehouse/        # config, logger, sanitize, bigquery_loader, local_engine, dbt_validator, pipeline
└── tests/                   # dbt DAG/SQL validator, incremental MERGE, governance & OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **BigQuery ELT + Declarative dbt** | In-memory Python/Pandas transformations | Pushes compute into BigQuery's serverless columnar engine with versioned lineage, auto-generated docs, and declarative `dbt test` gates. |
| **Partitioned & Clustered Incremental `MERGE` Facts** | Daily full-table rebuild of `fct_orders` | Cuts scanned bytes via `DATE` partition pruning (`order_date`) and clustering (`country, category, channel`). |
| **`maximum_bytes_billed` FinOps Guardrail + OAuth/ADC** | Uncapped queries & local SA JSON keys | Prevents accidental BigQuery bill spikes and eliminates static service-account key files in `dbt/profiles.yml`. |
| **Static `dbt_validator.py` + Local Mirror Engine** | Testing exclusively against live BigQuery | Catches `SELECT *`, secret leaks, and DAG regressions in CI at \$0 cloud cost. |

## Automatic Cleaning & BigQuery SQL Optimizations

- **Automatic Cleaning (`staging/`):** whitespace `TRIM`, `SAFE_CAST` / `SAFE.PARSE_DATE` / `SAFE.PARSE_TIMESTAMP` / `COALESCE`, deterministic `QUALIFY ROW_NUMBER()` deduplication, domain validation (`quantity > 0`, `unit_price > 0`, `0 <= discount_pct <= 100`), and `SHA-256` email pseudonymization.
- **BigQuery SQL Optimizations:** explicit column pruning (zero `SELECT *`), lightweight `VIEW` staging/intermediate layers, partitioned + clustered `TABLE` / `INCREMENTAL` (`merge`) marts, `SAFE_DIVIDE`, and `maximum_bytes_billed` cost guardrails in `dbt/profiles.yml`.

## OWASP Security Controls

- **A01 (`CWE-22`):** `safe_subpath()` and `validate_run_id()` prevent Path Traversal; dataset-scoped IAM (`raw_retail` read-only for dbt, `marts_retail` read-only for Looker Studio) and GCS `--public-access-prevention`.
- **A02 (`CWE-798`, PII):** `dbt/profiles.yml` enforces `method: oauth` (ADC, zero local JSON keys); `dbt_validator.py` blocks private keys / `keyfile_json`; customer emails are hashed (`SHA-256`) and masked in quarantine.
- **A03 / A04 / A05:** regex validation on GCP identifiers and provisioning scripts (`[ValidatePattern]`), leading-space-aware CSV Formula Injection sanitization (`CWE-1236`), `MAX_INPUT_FILE_MB` limit, and non-root `Containerfile` (`appuser`, UID `10001`).

## Rust Integration & Native Acceleration

The local analytical engine (`src/bq_warehouse/local_engine.py`) integrates the shared native **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md)) via `src/bq_warehouse/sanitize.py`—a zero-dependency `cdylib` loaded in-process with `ctypes`—to accelerate PII hashing, `CWE-1236` sanitization, and dimensional surrogate key generation.

| Consumer Module | Rust Functions (`portfolio_fast_core`) | Pipeline Usage | Automatic Fallback |
| :--- | :--- | :--- | :--- |
| `src/bq_warehouse/sanitize.py` (called by `local_engine.py`) | `surrogate_key_rs` | `surrogate_key(*parts)` for `customer_sk`, `product_sk`, `order_sk`, and daily KPI keys with **byte-for-byte parity** against `dbt/macros/surrogate_key.sql` (`TO_HEX(SHA256(CONCAT(..., '\|', ...)))` and `_null_` sentinel) | Pure Python (`hashlib.sha256` joining on `\|` with `_null_` sentinel) |
| `src/bq_warehouse/sanitize.py` (called by `local_engine.py`) | `hash_pii_email_rs` | `hash_pii_email()` for deterministic `SHA-256` pseudonymization in `dim_customers.email_hash` | Pure Python (`hashlib.sha256` over `strip().lower()`) |
| `src/bq_warehouse/sanitize.py` (called by `local_engine.py`) | `sanitize_csv_value_rs` | `sanitize_csv_value()` for OWASP `CWE-1236` quarantine CSV exports | Zero-dependency pure Python (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Optional Build & Install

When `portfolio_fast_core` is not installed, `src/bq_warehouse/sanitize.py` transparently falls back to pure Python while preserving exact byte-for-byte parity with the BigQuery `dbt` models. To enable native Rust acceleration:

```powershell
# 1. Build the shared Rust crate in release mode (from 07-bigquery-warehouse root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build commands and `cargo test` instructions.

## Setup & Local Execution (Zero Cloud Cost)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validate dbt project (DAG, tests, BigQuery SQL optimizations & OWASP)
bq-warehouse --validate-dbt --export-dag

# 2. Run Batch 1 (initial dimensions, facts, BI marts & Hive-partitioned Parquet)
bq-warehouse --batch-file data/source/orders_batch_1.csv --show-kpis --json-summary

# 3. Run Batch 2 incrementally (updates BQ-2025-0002 via MERGE + adds February + reconciles)
bq-warehouse --batch-file data/source/orders_batch_2.csv --show-kpis --json-summary

# 4. Run full test suite (dbt validator, incremental warehouse & OWASP)
pytest -v
```

## Cloud Deployment & Data Loading (Multi-Cloud: Native GCP + Portable AWS & Microsoft Azure Equivalents)

> **Native vs. Portable Coverage:** This repository ships with **built-in native Google Cloud Platform scripts, loader, and SQL** (`scripts/setup_bigquery.ps1`, `scripts/setup_bigquery.sh`, `scripts/cleanup_bigquery.ps1`, `src/bq_warehouse/bigquery_loader.py`, `dbt/profiles.yml` for `dbt-bigquery`, and `sql/01_bigquery_datasets_and_iam.sql`). The layered `dbt/` project (`Raw → Staging → Intermediate → Marts`) and incremental dimensional design are portable to **AWS (Redshift / Athena + S3)** and **Microsoft Azure (Synapse / Fabric Warehouse + ADLS Gen2)** by switching the dbt adapter (`dbt-redshift` / `dbt-athena` / `dbt-synapse` / `dbt-fabric`) and mapping dialect-specific functions (`SAFE_CAST` → `TRY_CAST`, `TO_HEX(SHA256(...))` → `SHA2(..., 256)` / `HASHBYTES('SHA2_256', ...)`).

### Multi-Cloud Service Mapping Table

| Layer / Capability | Google Cloud Platform (GCP — **Native**) | Amazon Web Services (AWS — **Portable**) | Microsoft Azure (**Portable**) |
| :--- | :--- | :--- | :--- |
| **Storage / Raw Landing** | Google Cloud Storage (`gs://<BUCKET>/raw/`) with PAP + UBLA | Amazon S3 (`s3://<BUCKET>/raw/`) with SSE-S3 & Block Public Access | ADLS Gen2 (`abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/`) with HNS |
| **Warehouse / ELT Engine** | **Google BigQuery** (`raw_retail`, `staging_retail`, `marts_retail`) + **`dbt-bigquery`** | **Amazon Redshift Serverless** (`dbt-redshift`) or **Amazon Athena** (`dbt-athena-community`) | **Azure Synapse Dedicated/Serverless** (`dbt-synapse`) or **Microsoft Fabric Warehouse** (`dbt-fabric`) |
| **BI / Serving Layer** | **Looker Studio** (`dashboards/looker_studio_spec.md`, `sql/02_looker_studio_queries.sql`) | **Amazon QuickSight** connected to `marts_retail` | **Microsoft Power BI** (DirectQuery / Direct Lake on `marts_retail`) |
| **Secrets & IAM Auth** | OAuth / ADC (`gcloud auth application-default login`) + Workload Identity + Service Account `sa-bq-dbt-warehouse` + Secret Manager | IAM Role / OIDC + Redshift IAM Auth + AWS Secrets Manager | Microsoft Entra ID Managed Identity (`authentication: CLI` / `ActiveDirectoryMSI`) + Azure Key Vault |
| **Monitoring & FinOps** | `maximum_bytes_billed` (`dbt/profiles.yml`) + BigQuery `INFORMATION_SCHEMA.JOBS` + Cloud Monitoring | Redshift Query Monitoring Rules (QMR) / Athena Workgroup byte caps + CloudWatch | Synapse Query Store / Workload Management + Azure Monitor / Cost Management |

---

### Google Cloud Platform (GCP) Integration

**Built-in repo support** (`scripts/setup_bigquery.{ps1,sh}`, `src/bq_warehouse/bigquery_loader.py`, `dbt/profiles.yml`, `sql/01_bigquery_datasets_and_iam.sql`, `sql/02_looker_studio_queries.sql`).

1. **Provision GCS bucket, BigQuery datasets (`raw_retail`, `staging_retail`, `marts_retail`), and least-privilege Service Account:**

   ```powershell
   gcloud auth login
   .\scripts\setup_bigquery.ps1 -ProjectId "<PROJECT_ID>" -BucketName "<BUCKET>" -Location "US"
   ```

   *(On Linux/macOS: `./scripts/setup_bigquery.sh <PROJECT_ID> <BUCKET> US`)*

2. **Authenticate via Application Default Credentials (OAuth / ADC; use Workload Identity Federation in CI/CD) and install BigQuery/dbt extras:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   pip install -e ".[bigquery]"
   ```

3. **Upload CSVs (`data/source/*.csv`) to Cloud Storage and load `raw_retail` tables in BigQuery:**

   Option A — using the built-in Python GCS→BigQuery loader (`EXECUTION_MODE=bigquery` honors `BQ_LOCATION`, ensures dataset labels/retention, and loads all 3 `STRING` tables):

   ```powershell
   $env:EXECUTION_MODE = "bigquery"
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:GCS_BUCKET_NAME = "<BUCKET>"
   $env:BQ_LOCATION = "US"   # or EU, southamerica-east1, northamerica-northeast1
   bq-warehouse --json-summary
   ```

   Option B — manually via `gcloud storage` and `bq load` (always passing `--location=$env:BQ_LOCATION`):

   ```powershell
   $env:BQ_LOCATION = "US"
   gcloud storage cp data/source/customers.csv "gs://<BUCKET>/raw/customers/"
   gcloud storage cp data/source/products.csv "gs://<BUCKET>/raw/products/"
   gcloud storage cp data/source/orders_batch_*.csv "gs://<BUCKET>/raw/orders/"

   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="customer_id:STRING,full_name:STRING,email:STRING,country:STRING,segment:STRING,signup_date:STRING" `
     "<PROJECT_ID>:raw_retail.raw_customers" "gs://<BUCKET>/raw/customers/customers.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="product_id:STRING,product_name:STRING,category:STRING,brand:STRING,unit_cost:STRING,list_price:STRING" `
     "<PROJECT_ID>:raw_retail.raw_products" "gs://<BUCKET>/raw/products/products.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="order_id:STRING,order_date:STRING,customer_id:STRING,product_id:STRING,channel:STRING,status:STRING,quantity:STRING,unit_price:STRING,discount_pct:STRING,updated_at:STRING" `
     "<PROJECT_ID>:raw_retail.raw_orders" "gs://<BUCKET>/raw/orders/orders_batch_*.csv"
   ```

4. **Compile, run, test, and document the `dbt` pipeline against BigQuery (and apply granular BI grants from `sql/01_bigquery_datasets_and_iam.sql`):**

   ```powershell
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:BQ_LOCATION = "US"
   $env:DBT_PROFILES_DIR = "$PWD\dbt"

   dbt debug --project-dir dbt --profiles-dir dbt
   dbt source freshness --project-dir dbt --profiles-dir dbt --target dev
   dbt compile --project-dir dbt --profiles-dir dbt --target dev
   dbt run --project-dir dbt --profiles-dir dbt --target dev
   dbt test --project-dir dbt --profiles-dir dbt --target dev
   dbt docs generate --project-dir dbt --profiles-dir dbt --target dev
   ```

5. **Connect Looker Studio & clean up afterwards:**
   Follow `dashboards/looker_studio_spec.md` using `marts_retail.mart_daily_kpis` and `marts_retail.vw_customer_ltv_masked`, verify KPIs with `sql/02_looker_studio_queries.sql`, and remove resources when done:

   ```powershell
   .\scripts\cleanup_bigquery.ps1 -ProjectId "<PROJECT_ID>" -BucketName "<BUCKET>"
   ```

---

### AWS Integration

**Portable equivalent:** reuses `data/source/*.csv`, the layered `dbt/` DAG (`stg_*` → `int_orders_enriched` → `dim_*`/`fct_orders`/`mart_*`), and incremental `MERGE` modeling on **Amazon S3 + Redshift Serverless (or Amazon Athena)**.

1. **Authenticate via IAM / SSO and provision a private S3 landing bucket:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   aws s3 cp data/source/customers.csv "s3://<BUCKET>/raw/customers/" --sse AES256
   aws s3 cp data/source/products.csv "s3://<BUCKET>/raw/products/" --sse AES256
   aws s3 cp data/source/ "s3://<BUCKET>/raw/orders/" --recursive --exclude "*" --include "orders_batch_*.csv" --sse AES256
   ```

2. **Provision Redshift Serverless (or Athena Workgroup) with least-privilege IAM Role & Secrets Manager:**

   ```powershell
   aws redshift-serverless create-namespace --namespace-name "retail-dw-ns" --db-name "retail_dw" `
     --default-iam-role-arn "arn:aws:iam::<ACCOUNT_ID>:role/<REDSHIFT_S3_ROLE>" --region <AWS_REGION>
   aws redshift-serverless create-workgroup --workgroup-name "retail-dw-wg" --namespace-name "retail-dw-ns" `
     --base-capacity 8 --publicly-accessible false --region <AWS_REGION>
   ```

3. **Load Raw tables from S3 using Redshift `COPY` with IAM Role (zero static keys):**

   ```sql
   CREATE SCHEMA IF NOT EXISTS raw_retail;
   COPY raw_retail.raw_orders
   FROM 's3://<BUCKET>/raw/orders/'
   IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/<REDSHIFT_S3_ROLE>'
   FORMAT AS CSV IGNOREHEADER 1 REGION '<AWS_REGION>';
   ```

4. **Run the ported `dbt/` project with `dbt-redshift` (or `dbt-athena-community`):**

   ```powershell
   pip install dbt-redshift
   # Configure a `type: redshift` profile with `method: iam` (no hardcoded password)
   # and map `SAFE_CAST` -> `TRY_CAST` and `TO_HEX(SHA256(email))` -> `SHA2(email, 256)` in dbt/models/staging/
   dbt run --project-dir dbt --profiles-dir <AWS_PROFILES_DIR> --target dev
   dbt test --project-dir dbt --profiles-dir <AWS_PROFILES_DIR> --target dev
   ```

   *(On **Amazon Athena**, register Glue external tables over `s3://<BUCKET>/raw/` and use `dbt-athena-community` with `table_type: iceberg` to support `incremental_strategy: merge` on `fct_orders`.)*

---

### Microsoft Azure Integration

**Portable equivalent:** reuses `data/source/*.csv` and the layered `dbt/` architecture on **ADLS Gen2 + Azure Synapse Analytics (or Microsoft Fabric Data Warehouse)** with Entra ID auth.

1. **Authenticate via Microsoft Entra ID (`az login` / Managed Identity) and upload raw CSVs to ADLS Gen2:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "datalake" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/customers.csv" --path "raw/customers/customers.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/products.csv" --path "raw/products/products.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/orders_batch_1.csv" --path "raw/orders/orders_batch_1.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/orders_batch_2.csv" --path "raw/orders/orders_batch_2.csv" --auth-mode login --overwrite
   ```

2. **Ingest `raw_retail` into Azure Synapse / Fabric Warehouse via `COPY INTO` with Managed Identity (storing config/secrets in Azure Key Vault):**

   ```sql
   COPY INTO raw_retail.raw_orders
   FROM 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/datalake/raw/orders/'
   WITH (FILE_TYPE = 'CSV', FIRSTROW = 2, CREDENTIAL = (IDENTITY = 'Managed Identity'));
   ```

3. **Run the ported `dbt/` project with `dbt-synapse` or `dbt-fabric` (Entra ID `CLI` / `ActiveDirectoryMSI` auth):**

   ```powershell
   pip install dbt-fabric   # or: pip install dbt-synapse
   # Configure `authentication: CLI` (dev) or `ActiveDirectoryMSI` (CI/CD / prod)
   # and map `SAFE_CAST` -> `TRY_CAST` and `TO_HEX(SHA256(email))` -> `LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', email), 2))`
   dbt run --project-dir dbt --profiles-dir <AZURE_PROFILES_DIR> --target dev
   dbt test --project-dir dbt --profiles-dir <AZURE_PROFILES_DIR> --target dev
   ```

4. **BI serving & governance:** expose `marts_retail.mart_daily_kpis` and masked `vw_customer_ltv_masked` to **Power BI** (paired with Synapse/Fabric Dynamic Data Masking and Microsoft Purview lineage).

## Container Execution (Podman or Docker)

```powershell
podman build -t bq-warehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" bq-warehouse:latest --show-kpis --json-summary
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
