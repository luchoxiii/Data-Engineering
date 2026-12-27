# 02. Basic Data Lake on GCP

> **Language:** [Español](README.md) | **English**

Reproducible **Google Cloud Platform** Data Lake that lands original CSV and JSON files in a `raw/` zone, validates and converts them into **Hive-partitioned Snappy Parquet** using **PyArrow** in a `processed/` zone, and exposes them in **BigQuery** as both a Hive-partitioned external table and a partitioned/clustered native table.

Includes `STORAGE_MODE=local` to emulate bucket zones locally at zero cost, plus **Podman/Docker** and **OWASP** security controls.

## Architecture Pattern

- **Pattern:** **Multi-Zone Data Lake (Raw / Processed) + Serverless Lake-to-Warehouse (ELT on GCP)**.
- **Why this pattern:** decouples low-cost immutable Object Storage (Cloud Storage `raw/` + Hive-partitioned Parquet in `processed/`) from serverless analytics in BigQuery (external + partitioned/clustered native tables), minimizing scan cost while preserving raw lineage.

## Architecture & Data Flow

```mermaid
flowchart LR
    A["CSV / JSON in data/source/"] --> B["Raw Ingestion (ingest_raw.py)"]
    B --> C["Cloud Storage: raw/orders/ingestion_date=YYYY-MM-DD/"]
    C --> D["PyArrow Transform (transform_parquet.py)"]
    D -->|"Invalid rows"| E["Sanitized Quarantine CSV (data/quarantine/)"]
    D -->|"Hive-partitioned Parquet"| F["Cloud Storage: processed/orders/category=.../order_year=.../order_month=.../"]
    F --> G["BigQuery External Table (orders_external)"]
    F --> H["BigQuery Native Table (orders_processed)"]
```

## Project Structure

```text
02-gcp-data-lake/
├── README.md / README.en.md
├── .env.example · Containerfile · pyproject.toml · requirements.txt
├── scripts/                 # setup_gcp.{ps1,sh}, cleanup_gcp.{ps1,sh}
├── sql/                     # 01_bigquery_tables.sql, 02_analytics_queries.sql
├── src/gcp_datalake/        # config, storage, ingest_raw, transform_parquet, load_bigquery, pipeline, logger
└── tests/                   # Hive partitioning, PyArrow, mocked GCS/BQ, and OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Immutable `raw/` + `processed/` zones** | Overwriting source files in place | Preserves raw audit lineage and supports deterministic reprocessing without re-extracting upstream systems. |
| **Hive-partitioned Snappy Parquet** | Querying raw CSV/JSON in BigQuery | Achieves ~4–8× columnar compression and Hive partition pruning (`category`/`order_year`/`order_month`), lowering BigQuery scan bytes. |
| **External + Native Partitioned/Clustered Tables** | External table only | Combines zero-copy exploration over GCS (`orders_external`) with high-performance BI reads on `orders_processed` (`DATE` partition + `category, channel` clustering). |
| **Dual Mode (`local` / `gcs`) + Optional Rust** | Hard GCP dependency for dev/CI | Enables \$0 deterministic local runs plus optional `portfolio_fast_core` Rust acceleration for `CWE-1236` sanitization. |

## Security Controls (OWASP)

- **A01 — Path Traversal & Least Privilege (`CWE-22`):** `validate_object_key()` + `is_relative_to()` prevent directory escapes; `category` partition values are restricted to `^[a-z0-9_-]{1,50}$`; GCP provisioning scripts enforce `--public-access-prevention` and dataset-scoped `GRANT roles/bigquery.dataEditor ON SCHEMA`.
- **A03 — Injection (`CWE-20`, `CWE-78`, `CWE-1236`):** strict regex validation on GCP/BigQuery identifiers and PowerShell/Bash script parameters; CSV Formula Injection sanitization on quarantine exports.
- **A04 / A05 — DoS & Container Hardening (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` limit on both ingestion and raw-to-parquet transformation; non-root `appuser` (UID `10001`) in `Containerfile`.

## Rust Integration & Native Acceleration

This project integrates the shared **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md))—a zero-dependency native `cdylib` loaded in-process via `ctypes`—to accelerate OWASP `CWE-1236` sanitization when exporting rejected records to quarantine CSVs.

| Consumer Module | Rust Functions (`portfolio_fast_core`) | Pipeline Usage | Automatic Fallback |
| :--- | :--- | :--- | :--- |
| `src/gcp_data_lake/transform_parquet.py` | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` (single cell) and `save_quarantine()` (column-wise batch sanitization preserving pure negative numbers) | Zero-dependency pure-Python implementation (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) when the native binary is absent |

### Optional Build & Install

When `portfolio_fast_core` is not installed (for example in minimal Linux containers), `src/gcp_data_lake/transform_parquet.py` automatically falls back to pure Python with full functional parity. To enable native Rust acceleration:

```powershell
# 1. Build the shared Rust crate in release mode (from 02-gcp-data-lake root)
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
```

### Local mode (no GCP account required)

```powershell
gcp-datalake --storage-mode local
```

## Cloud Deployment & Data Loading (Multi-Cloud Guide: Native GCP, AWS & Azure)

> **Repository Support Model:**
> - **Native GCP Integration:** includes the built-in `STORAGE_MODE=gcs` backend, IaC provisioning scripts (`scripts/setup_gcp.ps1`, `scripts/setup_gcp.sh`, `scripts/cleanup_gcp.ps1`), and BigQuery DDLs (`sql/01_bigquery_tables.sql`, `sql/02_analytics_queries.sql`).
> - **Portable AWS & Microsoft Azure Integration:** the same `gcp-datalake --storage-mode local` CLI and `Containerfile` output Hive-partitioned Snappy Parquet (`data/lake/processed/orders/category=.../order_year=.../order_month=.../`) that can be queried directly via **Amazon S3 + AWS Glue + Amazon Athena** or **ADLS Gen2 + Azure Synapse Serverless SQL / Microsoft Fabric**.

### Multi-Cloud Service Mapping Table

| Data Lake Layer | Google Cloud Platform (Native) | AWS (Portable) | Microsoft Azure (Portable) |
| :--- | :--- | :--- | :--- |
| **Object Storage (`raw/` + `processed/`)** | Cloud Storage (`gs://<BUCKET>/`) | Amazon S3 (`s3://<BUCKET>/`) | ADLS Gen2 (`abfss://datalake@<STORAGE_ACCOUNT>.dfs.core.windows.net/`) |
| **Compute & Orchestration** | Cloud Run Jobs + Cloud Scheduler (`gcp-datalake --storage-mode gcs`) | ECS Fargate / AWS Glue Python Shell + EventBridge | Azure Container Apps Jobs / ADF + `Containerfile` |
| **Catalog & Query Engine** | BigQuery (`orders_external` + `orders_processed`) | AWS Glue Data Catalog + Amazon Athena | Azure Synapse Serverless SQL (`OPENROWSET`) / Fabric |
| **Secrets & IAM Auth** | ADC / Workload Identity Federation / Service Account | IAM Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity (`--auth-mode login`) + Key Vault |
| **Observability & Cost Tracking** | Cloud Logging + `INFORMATION_SCHEMA.JOBS` | CloudWatch Logs + Athena Query History / Cost Explorer | Azure Monitor + Synapse SQL Request History |

---

### Google Cloud Platform (GCP) Integration *(Native in Repo)*

1. **Provision GCP resources** (GCS bucket with public-access prevention, BigQuery dataset, and least-privilege Service Account):

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp.ps1 -ProjectId "<PROJECT_ID>" -BucketName "<BUCKET>"
   ```

   *(On Linux/macOS: `./scripts/setup_gcp.sh <PROJECT_ID> <BUCKET>`)*

2. **Authenticate using Application Default Credentials (ADC)** (preferred over downloadable JSON keys):

   ```powershell
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   ```

3. **Configure `.env` for GCP:**

   ```env
   STORAGE_MODE=gcs
   GCP_PROJECT_ID=<PROJECT_ID>
   GCP_LOCATION=US
   GCS_BUCKET_NAME=<BUCKET>
   BQ_DATASET=retail_datalake
   BQ_TABLE=orders_processed
   BQ_EXTERNAL_TABLE=orders_external
   ```

4. **Upload raw files, write Hive-partitioned Parquet, and load into BigQuery:**

   `gcp-datalake` uploads `data/source/*.{csv,json}` to `gs://<BUCKET>/raw/orders/ingestion_date=YYYY-MM-DD/`, converts valid rows to Snappy Parquet under `processed/orders/`, and refreshes both `orders_external` (Hive-partitioned) and `orders_processed` (partitioned/clustered native table):

   ```powershell
   gcp-datalake --storage-mode gcs --ingestion-date 2025-02-28
   ```

   *(Optional manual raw upload: `gcloud storage cp data/source/* gs://<BUCKET>/raw/orders/ingestion_date=2025-02-28/`, or deploy as a **Cloud Run Job** from `Containerfile` via `gcloud builds submit --tag <REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/gcp-datalake:latest .`.)*

5. **Verify GCS partitions and run BigQuery analytics:**

   ```powershell
   gcloud storage ls -r "gs://<BUCKET>/processed/orders/"
   (Get-Content sql/02_analytics_queries.sql -Raw).Replace('${GCP_PROJECT_ID}', '<PROJECT_ID>') | bq query --use_legacy_sql=false --project_id="<PROJECT_ID>" --location="US"
   ```

   *(For manual DDL execution in BigQuery Console, replace `<PROJECT_ID>` and `<GCS_BUCKET_NAME>` in `sql/01_bigquery_tables.sql`.)*

---

### AWS Integration *(Portable Pattern: S3 + Glue + Athena)*

Reuses the exact same PyArrow validator and Hive-partitioned Parquet output without requiring GCP credentials:

1. **IAM / OIDC auth and hardened S3 bucket provisioning (public access blocked):**

   ```bash
   aws sts get-caller-identity
   aws s3api create-bucket --bucket "<BUCKET>" --region "<REGION>"
   aws s3api put-public-access-block --bucket "<BUCKET>" \
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
   ```

2. **Build `raw/` & `processed/` Hive-partitioned zones via CLI or `Containerfile` and sync to S3:**

   ```bash
   gcp-datalake --storage-mode local --ingestion-date 2025-02-28

   aws s3 sync data/lake/raw/ "s3://<BUCKET>/raw/" --sse AES256
   aws s3 sync data/lake/processed/ "s3://<BUCKET>/processed/" --sse AES256
   aws s3 sync data/quarantine/ "s3://<BUCKET>/quarantine/" --sse AES256
   ```

3. **Catalog Hive partitions with AWS Glue and query via Amazon Athena:**

   ```bash
   aws glue create-database --database-input '{"Name":"retail_datalake"}' --region "<REGION>"

   aws glue create-crawler \
     --name "retail-orders-parquet-crawler" \
     --role "arn:aws:iam::<ACCOUNT_ID>:role/<GLUE_CRAWLER_ROLE>" \
     --database-name "retail_datalake" \
     --targets '{"S3Targets":[{"Path":"s3://<BUCKET>/processed/orders/"}]}' \
     --region "<REGION>"

   aws glue start-crawler --name "retail-orders-parquet-crawler" --region "<REGION>"

   aws athena start-query-execution \
     --query-string "SELECT category, order_year, order_month, ROUND(SUM(total_amount), 2) AS revenue FROM retail_datalake.orders GROUP BY 1, 2, 3 ORDER BY 2, 3, 1" \
     --query-execution-context Database=retail_datalake \
     --result-configuration "OutputLocation=s3://<BUCKET>/athena-results/" \
     --region "<REGION>"
   ```

---

### Microsoft Azure Integration *(Portable Pattern: ADLS Gen2 + Synapse Serverless SQL)*

1. **Entra ID authentication (`az login`) and hardened ADLS Gen2 storage account:**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az storage account create \
     --name "<STORAGE_ACCOUNT>" \
     --resource-group "<RESOURCE_GROUP>" \
     --location "<REGION>" \
     --sku Standard_LRS \
     --kind StorageV2 \
     --hns true \
     --min-tls-version TLS1_2 \
     --allow-blob-public-access false

   az storage fs create --name datalake --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   ```

2. **Generate Hive-partitioned Parquet zones (locally or in Azure Container Apps Jobs via `Containerfile`) and upload to ADLS Gen2:**

   ```bash
   gcp-datalake --storage-mode local --ingestion-date 2025-02-28

   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system datalake --source "data/lake/raw" --destination-path "raw" --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system datalake --source "data/lake/processed" --destination-path "processed" --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system datalake --source "data/quarantine" --destination-path "quarantine" --auth-mode login
   ```

3. **Query Hive-partitioned Parquet directly in Azure Synapse Serverless SQL (or Fabric Warehouse):**

   ```sql
   SELECT
       r.filepath(1) AS category,
       CAST(r.filepath(2) AS INT) AS order_year,
       CAST(r.filepath(3) AS INT) AS order_month,
       ROUND(SUM(total_amount), 2) AS revenue
   FROM OPENROWSET(
       BULK 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/datalake/processed/orders/category=*/order_year=*/order_month=*/*.parquet',
       FORMAT = 'PARQUET'
   ) AS r
   GROUP BY r.filepath(1), r.filepath(2), r.filepath(3);
   ```

### Container execution (Podman or Docker)

```powershell
podman build -t gcp-datalake:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" gcp-datalake:latest
```

### Tests & Cleanup

```powershell
pytest -v
.\scripts\cleanup_gcp.ps1 -ProjectId "your-gcp-project" -BucketName "your-unique-bucket"
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
