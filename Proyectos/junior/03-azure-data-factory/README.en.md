# 03. Azure Data Factory Integration

> **Language:** [Español](README.md) | **English**

Parameterized data integration pipeline using **Azure Data Factory (ADF)**, **Azure Data Lake Storage Gen2 (ADLS Gen2)**, and **Azure SQL Database**, built with **OWASP** security controls (Managed Identity, Key Vault, TLS 1.2, automated ADF secret/TLS validator) and local emulation compatible with **Podman** and **Docker** (Azurite).

## Architecture Pattern

- **Pattern:** **Cloud-Native Orchestrated Integration (Parameterized ELT: Landing → ADLS Gen2 Raw → SQL Staging → MERGE Curated)**.
- **Why this pattern:** decouples declarative parameterized data movement (Azure Data Factory) from hierarchical Data Lake storage (ADLS Gen2) and transactional SQL consolidation (`MERGE`), enabling date-based reprocessing with Managed Identity and zero hardcoded secrets.

## Architecture & Data Flow

```mermaid
flowchart LR
    A["Source CSV (landing/sales)"] --> B["ADF: ValidateSourceFile"]
    B --> C["ADF: CopySourceToAdlsRaw"]
    C --> D["ADLS Gen2: raw/sales/processing_date=YYYY-MM-DD/"]
    D --> E["Validation & Quarantine (CWE-1236)"]
    E --> F["ADF: CopyAdlsToSqlStaging (adf.stg_sales)"]
    F --> G["ADF: MergeStagingToCurated (usp_merge_sales_from_staging)"]
    G --> H[("Azure SQL: adf.sales_curated + adf.pipeline_runs")]
```

## Project Structure

```text
03-azure-data-factory/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── adf/                     # linked_services/, datasets/, pipelines/, triggers/ (declarative JSON)
├── scripts/                 # setup_azure.ps1, deploy_adf_artifacts.ps1, cleanup_azure.ps1
├── sql/                     # 01_schema_azure_sql.sql, 02_analytics_queries.sql
├── src/adf_pipeline/        # config, adls_storage, transform, sql_loader, adf_validator, pipeline, logger
└── tests/                   # ADF artifact validation, local emulation, idempotent MERGE & OWASP suite
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Parameterized Declarative ELT (`processingDate`)** | Hardcoded file-copy scripts | Supports date-based backfills and clean `dev`/`prod` promotion without code edits. |
| **System-Assigned Managed Identity + Key Vault** | Storage account keys, SAS, or SQL passwords | Eliminates static secrets (OWASP A02 / CWE-798) with container-scoped RBAC. |
| **SQL Staging (`adf.stg_sales`) + Transactional `MERGE`** | Direct inserts into curated table | Guarantees atomic, idempotent consolidation (`usp_merge_sales_from_staging`) with zero duplicates on retries. |
| **Static `adf_validator.py` + `CWE-1236` Quarantine** | Deploying raw ADF JSON unchecked | Catches leaked credentials or weak TLS pre-deploy and sanitizes `CWE-1236` quarantine exports in pure Python (with optional `portfolio_fast_core` Rust integration). |

## ADF Artifacts (`adf/`)

- **Linked Services (`adf/linked_services/`):** `ls_key_vault.json`, `ls_adls_gen2.json`, and `ls_azure_sql.json` using System-Assigned Managed Identity, `encrypt: "mandatory"`, and `trustServerCertificate: false`.
- **Parameterized Datasets (`adf/datasets/`):** `ds_source_sales_csv.json`, `ds_adls_sales_raw.json`, and `ds_azure_sql_stg_sales.json`.
- **Pipeline & Trigger:** `pl_ingest_sales_to_sql.json` (`Validation` → `Copy` → `Copy` with `additionalColumns` → `StoredProcedure` deduplicated `MERGE`) and `tr_daily_sales_ingestion.json`.

## OWASP Security Controls

- **A01 (`CWE-22`):** `validate_adls_path()` + `is_relative_to()` anti-Path Traversal; container-scoped RBAC and `--allow-blob-public-access false` in `setup_azure.ps1`.
- **A02 (`CWE-798`, `CWE-319`):** `adf_validator.py` scans all ADF JSON files to reject hardcoded secrets and weak SQL TLS settings.
- **A03 (`CWE-78`, `CWE-89`, `CWE-1236`):** `[ValidatePattern]` on PowerShell scripts, parameterized SQL, and CSV Formula Injection sanitization.
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` limit, non-root `Containerfile`, and Azurite bound to `127.0.0.1` with `no-new-privileges:true`.

## Rust Integration & Native Acceleration

- **Current status:** this project runs **pure Python** locally (`src/adf_integration/transform.py` implements `sanitize_csv_value()` directly in Python and does not currently import `portfolio_fast_core`) and relies on native **Azure Data Factory** and **Azure SQL Database** (`usp_merge_sales_from_staging`) in the cloud.
- **Optional acceleration for high-volume local pre-processing:** if scaling local CSV quarantine sanitization (`CWE-1236`) or adding PII hashing prior to ADLS Gen2 / ADF ingestion, the shared **`portfolio_fast_core`** Rust crate ([rust_core/README.md](../../../rust_core/README.md))—exposing `sanitize_csv_batch` and `hash_pii_batch`—can optionally be built and installed while retaining an automatic zero-dependency pure-Python fallback:

```powershell
# 1. Build the shared Rust crate in release mode (from 03-azure-data-factory root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for full Linux/macOS instructions and the exported function catalog.

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# Validate ADF JSON artifacts and OWASP security rules
adf-pipeline --validate-adf

# Run local parameterized pipeline emulation
adf-pipeline --processing-date 2025-02-28

# Optional: start Azurite emulator with Podman or Docker
podman compose up -d          # or: docker compose up -d

# Run test suite (functional + OWASP)
pytest -v
```

## Cloud Deployment & Data Loading (Multi-Cloud Guide: Native Azure, AWS & GCP)

> **Repository Support Model:**
> - **Native Microsoft Azure Integration:** includes declarative Azure Data Factory JSON artifacts (`adf/linked_services/`, `adf/datasets/`, `adf/pipelines/pl_ingest_sales_to_sql.json`, `adf/triggers/tr_daily_sales_ingestion.json`), IaC scripts (`scripts/setup_azure.ps1`, `scripts/deploy_adf_artifacts.ps1`, `scripts/cleanup_azure.ps1`), T-SQL `MERGE` schema (`sql/01_schema_azure_sql.sql`, `sql/02_analytics_queries.sql`), and the static OWASP validator (`adf-pipeline --validate-adf`).
> - **Portable AWS & GCP Integration:** the exact same parameterized *Landing → Raw (`processing_date=YYYY-MM-DD`) → Validation/Quarantine (`Containerfile` + `adf-pipeline --processing-date`) → SQL Staging + `MERGE`* pattern runs cleanly on **Amazon S3 + Step Functions/ECS Fargate + Amazon RDS for SQL Server** or **Cloud Storage + Cloud Workflows/Cloud Run Jobs + Cloud SQL for SQL Server**, reusing `data/source/sales_daily.csv`, `Containerfile`, and `sql/01_schema_azure_sql.sql`.

### Multi-Cloud Service Mapping Table

| Integration Layer | Microsoft Azure (Native) | AWS (Portable) | Google Cloud Platform (Portable) |
| :--- | :--- | :--- | :--- |
| **Landing & Raw Data Lake** | ADLS Gen2 (`datalake/landing/sales` → `raw/sales/processing_date=...`) | Amazon S3 (`s3://<BUCKET>/landing/sales/` → `raw/sales/processing_date=...`) | Cloud Storage (`gs://<BUCKET>/landing/sales/` → `raw/sales/processing_date=...`) |
| **Parameterized Orchestration** | Azure Data Factory (`pl_ingest_sales_to_sql` + `tr_daily_sales_ingestion`) | AWS Step Functions + EventBridge + ECS Fargate (`Containerfile`) | Cloud Workflows + Cloud Scheduler + Cloud Run Jobs (`Containerfile`) |
| **SQL Database (Staging + `MERGE`)** | Azure SQL Database (`sql/01_schema_azure_sql.sql`) | Amazon RDS for SQL Server (`sql/01_schema_azure_sql.sql`) | Cloud SQL for SQL Server (`sql/01_schema_azure_sql.sql`) |
| **Secrets & IAM Auth** | Entra ID System-Assigned Managed Identity + Azure Key Vault | IAM Role / OIDC + AWS Secrets Manager | ADC / Workload Identity Federation + Secret Manager |
| **Observability & Audit** | ADF Monitor + Log Analytics + `adf.pipeline_runs` | CloudWatch Logs + Step Functions History + `adf.pipeline_runs` | Cloud Logging + Workflows Executions + `adf.pipeline_runs` |

---

### Microsoft Azure Integration *(Native in Repo)*

1. **Authenticate and provision hardened Azure infrastructure (ADLS Gen2 TLS 1.2, RBAC Key Vault, ADF with System-Assigned Managed Identity, and Entra-only Azure SQL):**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   .\scripts\setup_azure.ps1 `
     -ResourceGroup "<RESOURCE_GROUP>" `
     -StorageAccount "<STORAGE_ACCOUNT>" `
     -DataFactoryName "<ADF_NAME>" `
     -KeyVaultName "<KEY_VAULT>" `
     -SqlServerName "<SQL_SERVER_NAME>" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

2. **Upload landing CSVs to ADLS Gen2 (`landing/sales`) using Entra ID (`--auth-mode login`):**

   ```powershell
   az storage fs directory create `
     --name "landing/sales" `
     --file-system datalake `
     --account-name "<STORAGE_ACCOUNT>" `
     --auth-mode login

   az storage fs file upload `
     --source "data/source/sales_daily.csv" `
     --path "landing/sales/sales_daily.csv" `
     --file-system datalake `
     --account-name "<STORAGE_ACCOUNT>" `
     --auth-mode login `
     --overwrite
   ```

3. **Initialize Azure SQL Database schema and grant least-privilege access to ADF's Managed Identity:**

   ```powershell
   sqlcmd -S "<SQL_SERVER_NAME>.database.windows.net" -d "sqldb-retail-dw" `
     --authentication-method=ActiveDirectoryDefault `
     -i sql/01_schema_azure_sql.sql
   ```

   ```sql
   CREATE USER [<ADF_NAME>] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [<ADF_NAME>];
   ALTER ROLE db_datawriter ADD MEMBER [<ADF_NAME>];
   GRANT EXECUTE ON SCHEMA::adf TO [<ADF_NAME>];
   ```

4. **Validate and deploy declarative ADF artifacts (`adf/`) automatically via Azure CLI:**

   ```powershell
   adf-pipeline --validate-adf

   .\scripts\deploy_adf_artifacts.ps1 `
     -ResourceGroup "<RESOURCE_GROUP>" `
     -DataFactoryName "<ADF_NAME>" `
     -StorageAccount "<STORAGE_ACCOUNT>" `
     -KeyVaultName "<KEY_VAULT>" `
     -SqlServerFqdn "<SQL_SERVER_NAME>.database.windows.net" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

5. **Trigger a parameterized pipeline run (JSON format required by Azure CLI), inspect `sql/02_analytics_queries.sql`, and clean up afterwards:**

   ```powershell
   $params = '{"targetContainer":"datalake","sourceFolderPath":"landing/sales","sourceFileName":"sales_daily.csv","processingDate":"2025-02-28"}'
   az datafactory pipeline create-run `
     --resource-group "<RESOURCE_GROUP>" `
     --factory-name "<ADF_NAME>" `
     --name "pl_ingest_sales_to_sql" `
     --parameters $params

   # Remove all resources when finished
   .\scripts\cleanup_azure.ps1 -ResourceGroup "<RESOURCE_GROUP>"
   ```

---

### AWS Integration *(Portable Pattern: S3 + ECS Fargate / Step Functions + RDS for SQL Server)*

Replicates the parameterized *Landing → Date-partitioned Raw → Validation + Quarantine → T-SQL Staging/MERGE* flow on AWS:

1. **IAM / OIDC auth, Secrets Manager, and private S3 bucket:**

   ```bash
   aws sts get-caller-identity

   aws s3api create-bucket --bucket "<BUCKET>" --region "<REGION>"
   aws s3api put-public-access-block --bucket "<BUCKET>" \
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

   aws s3 cp data/source/sales_daily.csv "s3://<BUCKET>/landing/sales/sales_daily.csv" --sse AES256
   aws secretsmanager create-secret --name "adf-portable/sql-password" --secret-string "<STRONG_SQL_PASSWORD>" --region "<REGION>"
   ```

2. **Push `Containerfile` to ECR, run the date-parameterized processor, and sync raw/quarantine outputs to S3:**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/adf-pipeline:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/adf-pipeline:latest"

   adf-pipeline --processing-date 2025-02-28
   aws s3 sync data/adls_gen2/datalake/raw/ "s3://<BUCKET>/raw/" --sse AES256
   aws s3 sync data/quarantine/ "s3://<BUCKET>/quarantine/" --sse AES256
   ```

3. **Apply `sql/01_schema_azure_sql.sql` and verify on Amazon RDS for SQL Server:**

   ```bash
   SQL_PASS="$(aws secretsmanager get-secret-value --secret-id adf-portable/sql-password --query SecretString --output text --region <REGION>)"
   sqlcmd -S "<RDS_SQLSERVER_ENDPOINT>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/01_schema_azure_sql.sql
   sqlcmd -S "<RDS_SQLSERVER_ENDPOINT>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/02_analytics_queries.sql
   ```

   Schedule daily parameterized execution (matching `pl_ingest_sales_to_sql` + `tr_daily_sales_ingestion`) using **EventBridge Scheduler → AWS Step Functions** calling the ECS Fargate task and `EXEC adf.usp_merge_sales_from_staging @processing_date = '2025-02-28'`.

---

### Google Cloud Platform (GCP) Integration *(Portable Pattern: GCS + Cloud Run Jobs / Workflows + Cloud SQL for SQL Server)*

1. **ADC auth, private GCS bucket, and Secret Manager:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   gcloud storage buckets create "gs://<BUCKET>" --location="<REGION>" --uniform-bucket-level-access --public-access-prevention
   gcloud storage cp data/source/sales_daily.csv "gs://<BUCKET>/landing/sales/sales_daily.csv"

   printf '%s' "<STRONG_SQL_PASSWORD>" | gcloud secrets create adf-portable-sql-password --data-file=-
   ```

2. **Deploy `Containerfile` as a Cloud Run Job and archive raw partitions to GCS:**

   ```bash
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/adf-pipeline:latest" .

   gcloud run jobs deploy adf-sales-ingestion-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/adf-pipeline:latest" \
     --region="<REGION>" \
     --service-account="sa-adf-portable@<PROJECT_ID>.iam.gserviceaccount.com" \
     --args="--processing-date,2025-02-28"

   gcloud run jobs execute adf-sales-ingestion-job --region="<REGION>"
   gcloud storage cp -r data/adls_gen2/datalake/raw/* "gs://<BUCKET>/raw/"
   ```

3. **Initialize `sql/01_schema_azure_sql.sql` on Cloud SQL for SQL Server and run audit queries:**

   ```bash
   SQL_PASS="$(gcloud secrets versions access latest --secret=adf-portable-sql-password)"
   sqlcmd -S "<CLOUDSQL_IP>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/01_schema_azure_sql.sql
   sqlcmd -S "<CLOUDSQL_IP>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/02_analytics_queries.sql
   ```

   Trigger daily parameterized runs (`02:00 UTC`, mirroring `tr_daily_sales_ingestion.json`) via **Cloud Scheduler → Cloud Workflows**.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
