# 06. Lakehouse with Databricks & Delta Lake (Medallion Architecture)

> **Language:** [Español](README.md) | **English**

**Medallion Lakehouse (Bronze → Silver → Gold)** built with **Delta Lake ACID transactions**, **Time Travel**, physical optimization (**Compaction + Z-Order** with before/after benchmarking), **Unity Catalog governance (RBAC + dynamic PII masking)**, **Databricks Asset Bundle (`databricks.yml`)**, **OWASP** security controls, and **Podman / Docker** support.

Includes both **production Azure Databricks PySpark notebooks** (`notebooks/`) and a **locally runnable real Delta Lake engine** (`src/lakehouse/` powered by the official `deltalake` Rust/Arrow library) so you can execute real `_delta_log/` ACID `MERGE`, Time Travel, and `OPTIMIZE Z-ORDER` without cloud costs or a local JVM.

## Architecture Pattern

- **Pattern:** **Medallion Lakehouse Architecture (Bronze → Silver → Gold)** on an open transactional table format (**Delta Lake ACID** with `_delta_log`, `MERGE`, **Time Travel**, and `OPTIMIZE Z-ORDER`) governed by **Unity Catalog (Least-Privilege RBAC + Dynamic PII Masking)**.
- **Why this pattern:** combines Data Lake storage economics and schema flexibility with Data Warehouse ACID reliability, versioned auditability, and layered security governance.

## Medallion Architecture & Data Flow

```mermaid
flowchart LR
    A["ADLS Gen2 / Landing CSV"] --> B["Bronze (orders_raw)\nImmutable Delta Append"]
    B --> C["Silver (orders)\nQuality + SHA-256 PII + ACID MERGE\nPartitioned year/month + Z-ORDER"]
    C -->|"Invalid rows (PII masked)"| Q["Sanitized Quarantine CSV (CWE-1236)"]
    C --> D["Gold (daily_sales_summary & category_performance)\nDelta Marts for SQL / Power BI"]
    B -.-> U["Unity Catalog\nRBAC + Masking + Tags + Lineage"]
    C -.-> U
    D -.-> U
```

## Project Structure

```text
06-databricks-lakehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · databricks.yml · pyproject.toml
├── notebooks/               # 01_bronze_ingestion.py, 02_silver_cleaning.py, 03_gold_marts.py
├── sql/                     # 01_unity_catalog_governance.sql, 02_gold_analytics_queries.sql
├── src/lakehouse/           # config, logger, security, bronze, silver, gold, optimize, pipeline
└── tests/                   # Delta ACID MERGE, Time Travel, Z-Order, UC governance & OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Delta Lake Medallion (`Bronze → Silver → Gold`)** | Plain Parquet lake without transaction log | Delivers atomic commits (`_delta_log`), idempotent `MERGE`, controlled schema evolution, and auditable **Time Travel** (`VERSION AS OF`). |
| **Unity Catalog `USER_ISOLATION` + Portable Volumes** | Cloud-locked `abfss://`/`s3a://` paths | One `databricks.yml` deploys cleanly across **Azure, AWS, and GCP Databricks** with zero static keys and role-based Dynamic PII Masking. |
| **Compaction + `OPTIMIZE Z-ORDER`** | Uncompacted small Parquet files | Coalesces small files and co-locates filter columns to maximize data skipping and minimize metadata I/O. |
| **Real Local `deltalake` (Rust/Arrow) Engine** | Mandatory paid Databricks cluster for dev/CI | Executes genuine `_delta_log` ACID merges and optimizes locally with zero JVM or cloud spend. |

## Unity Catalog Governance (`sql/01_unity_catalog_governance.sql`)

| Role / Principal | `bronze` | `silver` | `gold` | PII Masking |
| :--- | :---: | :---: | :---: | :--- |
| `etl_service_principals` | `SELECT`, `MODIFY`, `CREATE` + Volume | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Service-level access on Bronze to compute real SHA-256 in Silver |
| `privacy_officer` | `SELECT` | `SELECT` | No access | Authorized unmasked audit view |
| `data_engineers` | `SELECT`, `MODIFY`, `CREATE` + Volume | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Bronze masked (`mask_raw_email`), full Silver hash |
| `data_analysts` | No access | `SELECT` | `SELECT` | Masked Silver hash (`mask_email_hash`) |
| `bi_service_principal` | No access | No access | `SELECT` | Aggregated PII-free Gold metrics only |

## OWASP Security Controls

- **A01 (`CWE-22`):** `safe_table_path()` prevents Path Traversal on Delta table paths; schema-scoped least-privilege RBAC in Unity Catalog.
- **A02 (PII & Secrets):** customer emails pseudonymized via `SHA-256` in Silver (and masked in quarantine); `validate_governance_artifacts()` rejects leaked Databricks `dapi...` tokens or storage account keys.
- **A03 (`CWE-20`, `CWE-1236`):** strict Unity Catalog identifier regexes and leading-space-aware CSV Formula Injection sanitization.
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` and `MAX_FIELD_LENGTHS` guards; non-root `Containerfile` (`appuser`, UID `10001`).

## Rust Integration & Native Acceleration

- **Current status:** in the cloud, heavy distributed compute is delegated natively to **Databricks Photon (C++ vectorized native engine) / Apache Spark JVM** (`notebooks/`). Locally, Delta Lake ACID table operations run on **`deltalake` (`delta-rs`, built on Rust + Apache Arrow)**, while security helpers in `src/lakehouse/security.py` (`hash_pii_email`, `sanitize_csv_value`) run in **pure Python** and **do not currently import `portfolio_fast_core`**.
- **Optional local quarantine & PII acceleration:** if scaling high-volume local batches in `src/lakehouse/silver.py` and you want native batch `CWE-1236` sanitization (`sanitize_csv_batch`) or `SHA-256` PII hashing (`hash_pii_batch`), you can build and install the shared **`portfolio_fast_core`** crate ([rust_core/README.md](../../../rust_core/README.md)) while maintaining an automatic zero-dependency pure-Python fallback:

```powershell
# 1. Build the shared Rust crate in release mode (from 06-databricks-lakehouse root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build commands and `cargo test` instructions.

## Setup & Execution (Real Local Delta Lake)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validate Unity Catalog SQL & databricks.yml governance
lakehouse-etl --validate-governance

# 2. Ingest Batch 1 (creates Bronze, Silver v0, and Gold Delta tables)
lakehouse-etl --batch-file data/landing/retail_orders_batch_1.csv --json-summary

# 3. Ingest Batch 2 with ACID MERGE + OPTIMIZE Z-ORDER benchmark
lakehouse-etl --batch-file data/landing/retail_orders_batch_2.csv --optimize --json-summary

# 4. Run tests (ACID MERGE, Time Travel, Optimize, Governance & OWASP)
pytest -v
```

## Cloud Deployment & Data Loading (Multi-Cloud: AWS, Microsoft Azure & GCP + Databricks Unity Catalog)

> **Native vs. Portable Coverage:** This project **natively** supports all 3 clouds in [databricks.yml](databricks.yml) via **Databricks Asset Bundles (DAB)** using **Unity Catalog Shared Access Mode (`USER_ISOLATION`)**, portable **Unity Catalog Volumes** (`/Volumes/<catalog>/bronze/landing`), and dedicated targets (`dev-aws`/`prod-aws`, `dev-azure`/`prod-azure`, `dev-gcp`/`prod-gcp`). The PySpark notebooks (`notebooks/01_bronze_ingestion.py`, `notebooks/02_silver_cleaning.py`, `notebooks/03_gold_aggregations.py`) and governance SQL (`sql/01_unity_catalog_governance.sql`, `sql/02_gold_analytics_queries.sql`) are 100% cloud-portable with zero hardcoded URLs or secrets.

### Multi-Cloud Service Mapping Table

| Layer / Capability | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Storage / Lakehouse** | Amazon S3 (`s3://<BUCKET>/...`) + Unity Catalog Volumes / External Locations (Delta Lake) | Azure Data Lake Storage Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/...`) + UC Volumes | Google Cloud Storage (`gs://<BUCKET>/...`) + Unity Catalog Volumes / External Locations |
| **Compute & Orchestration** | **AWS Databricks** (`dev-aws`/`prod-aws`, `m5d.large`, `aws_attributes`) · Native alternative: AWS Glue / EMR Serverless | **Azure Databricks** (`dev-azure`/`prod-azure`, `Standard_DS3_v2`, `azure_attributes`) · Native alternative: Microsoft Fabric / Synapse Spark | **GCP Databricks** (`dev-gcp`/`prod-gcp`, `n2-standard-4`, `gcp_attributes`) · Native alternative: Dataproc Serverless |
| **Warehouse / SQL Serving** | Databricks SQL Warehouse · Alternative: Amazon Athena / Redshift Spectrum (Delta tables) | Databricks SQL Warehouse · Alternative: Synapse Serverless SQL / Fabric SQL Analytics Endpoint | Databricks SQL Warehouse · Alternative: BigLake / BigQuery External Tables over Delta |
| **Secrets & IAM Auth** | IAM Role / Instance Profile + Databricks OAuth U2M/M2M (`databricks auth login`) + AWS Secrets Manager | Microsoft Entra ID Managed Identity / Access Connector for Azure Databricks + Azure Key Vault | GCP Service Account + Workload Identity Federation + GCP Secret Manager |
| **Monitoring & Observability** | Databricks System Tables + Amazon CloudWatch Logs / Metrics | Databricks System Tables + Azure Monitor / Log Analytics | Databricks System Tables + Google Cloud Logging / Cloud Monitoring |

**Common Prerequisite (all 3 clouds):**

1. Validate governance artifacts locally before deploying (`sql/01_unity_catalog_governance.sql` + `databricks.yml`):

   ```powershell
   lakehouse-etl --validate-governance
   ```

2. Run `sql/01_unity_catalog_governance.sql` on a **Databricks SQL Warehouse** to initialize the catalog (`retail_lakehouse_dev` / `retail_lakehouse_prod`), schemas (`bronze`, `silver`, `gold`), managed Volumes, `SET MASK` functions, and RBAC grants. *(If your metastore requires catalog-level storage, add `MANAGED LOCATION` to `CREATE CATALOG` using `s3://<BUCKET>/uc`, `abfss://...`, or `gs://<BUCKET>/uc`.)*
3. In production, execute `medallion_retail_job` as a Service Principal in `etl_service_principals` so `notebooks/02_silver_cleaning.py` hashes unmasked Bronze emails with `SHA-256`.

---

### AWS Integration

**Built-in repo support:** `dev-aws` / `prod-aws` targets in `databricks.yml` (`m5d.large`, `aws_attributes.availability: ON_DEMAND`) + Databricks OAuth + Amazon S3 External Location (`s3://`) or UC Volume.

1. **Authenticate via IAM / SSO & Databricks CLI OAuth (no static `AKIA...` keys or `dapi...` PATs):**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws sts get-caller-identity --profile <AWS_PROFILE>
   databricks auth login --host "https://<DEPLOYMENT>.cloud.databricks.com"
   ```

2. **Provision a private SSE-S3 encrypted bucket and upload `data/landing/*.csv`:**

   ```powershell
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   # Portable option (recommended): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # S3 External Location alternative (Unity Catalog requires s3://, never s3a://)
   aws s3 cp data/landing/ "s3://<BUCKET>/landing/orders/" --recursive --sse AES256 --region <AWS_REGION>
   ```

3. **Store optional external secrets in AWS Secrets Manager (referenced via Databricks Secret Scope when needed):**

   ```powershell
   aws secretsmanager create-secret --name "retail-lakehouse/dev/config" `
     --secret-string '{"uc_catalog":"retail_lakehouse_dev"}' --region <AWS_REGION>
   ```

4. **Validate, deploy, and run the Databricks Asset Bundle on AWS (`dev-aws` / `prod-aws`):**

   ```powershell
   databricks bundle validate -t dev-aws
   databricks bundle deploy -t dev-aws
   databricks bundle run medallion_retail_job -t dev-aws
   # With explicit S3 External Location:
   # databricks bundle run medallion_retail_job -t dev-aws --var="landing_path=s3://<BUCKET>/landing/orders"
   ```

5. **Verify Gold marts & Time Travel:** run `sql/02_gold_analytics_queries.sql` in Databricks SQL Warehouse (or expose Delta tables via AWS Glue Data Catalog for Amazon Athena).

---

### Microsoft Azure Integration

**Built-in repo support:** `dev-azure` / `prod-azure` targets in `databricks.yml` (`Standard_DS3_v2`, `azure_attributes.availability: ON_DEMAND_AZURE`) + Entra ID Managed Identity + ADLS Gen2 (`abfss://`) + Azure Key Vault.

1. **Authenticate via Microsoft Entra ID (`az login`) and Databricks CLI OAuth:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   databricks auth login --host "https://adb-<WORKSPACE_ID>.<RAND>.azuredatabricks.net"
   ```

2. **Provision ADLS Gen2 (hierarchical namespace enabled, public access blocked) and upload `data/landing/*.csv`:**

   ```powershell
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "datalake" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   # Portable option (recommended): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # ADLS Gen2 External Location alternative (with Access Connector Managed Identity granted Storage Blob Data Contributor)
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/landing/retail_orders_batch_1.csv" --path "landing/orders/retail_orders_batch_1.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/landing/retail_orders_batch_2.csv" --path "landing/orders/retail_orders_batch_2.csv" --auth-mode login --overwrite
   ```

3. **Manage secrets in Azure Key Vault (backing Azure Databricks Secret Scopes with RBAC):**

   ```powershell
   az keyvault create --name "<KEYVAULT_NAME>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --enable-rbac-authorization true
   ```

4. **Validate, deploy, and run the Medallion job on Azure Databricks (`dev-azure` / `prod-azure`):**

   ```powershell
   databricks bundle validate -t dev-azure
   databricks bundle deploy -t dev-azure
   databricks bundle run medallion_retail_job -t dev-azure
   # With explicit ADLS Gen2 External Location:
   # databricks bundle run medallion_retail_job -t dev-azure --var="landing_path=abfss://datalake@<STORAGE_ACCOUNT>.dfs.core.windows.net/landing/orders"
   ```

5. **Verification & BI consumption:** run `sql/02_gold_analytics_queries.sql` in Databricks SQL Warehouse and connect **Power BI** via `bi_service_principal` (read-only access to PII-free `gold`). *(Portable non-Databricks equivalent: run `notebooks/01_bronze_ingestion.py`–`03_gold_aggregations.py` in **Microsoft Fabric Spark / Synapse** over OneLake/ADLS Gen2.)*

---

### Google Cloud Platform (GCP) Integration

**Built-in repo support:** `dev-gcp` / `prod-gcp` targets in `databricks.yml` (`n2-standard-4`, `gcp_attributes.availability: ON_DEMAND_GCP`) + ADC / Workload Identity Federation + Cloud Storage (`gs://`).

1. **Authenticate via Google Cloud ADC / Workload Identity and Databricks CLI OAuth:**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   databricks auth login --host "https://<DEPLOYMENT>.gcp.databricks.com"
   ```

2. **Provision a private GCS bucket (UBLA + PAP) and upload `data/landing/*.csv`:**

   ```powershell
   gcloud storage buckets create "gs://<BUCKET>" --project="<PROJECT_ID>" --location="<GCP_REGION>" `
     --uniform-bucket-level-access --public-access-prevention

   # Portable option (recommended): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # GCS External Location alternative
   gcloud storage cp data/landing/*.csv "gs://<BUCKET>/landing/orders/"
   ```

3. **Store configuration/secrets in GCP Secret Manager (least-privilege Service Account access):**

   ```powershell
   gcloud services enable secretmanager.googleapis.com --project="<PROJECT_ID>"
   printf "retail_lakehouse_dev" | gcloud secrets create lakehouse-uc-catalog --data-file=- --project="<PROJECT_ID>"
   ```

4. **Validate, deploy, and run the Medallion job on GCP Databricks (`dev-gcp` / `prod-gcp`):**

   ```powershell
   databricks bundle validate -t dev-gcp
   databricks bundle deploy -t dev-gcp
   databricks bundle run medallion_retail_job -t dev-gcp
   # With explicit GCS External Location:
   # databricks bundle run medallion_retail_job -t dev-gcp --var="landing_path=gs://<BUCKET>/landing/orders"
   ```

5. **Verification & analytics serving:** run `sql/02_gold_analytics_queries.sql` in Databricks SQL Warehouse (`DESCRIBE HISTORY`, `VERSION AS OF 0`, daily KPIs, and category performance). *(Portable native GCP alternative without Databricks: execute Delta transformations on **Dataproc Serverless** and expose Gold Delta tables via **BigQuery BigLake**.)*

## Container Execution (Podman or Docker)

```powershell
# Podman
podman build -t databricks-lakehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary

# Docker
docker build -t databricks-lakehouse:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
