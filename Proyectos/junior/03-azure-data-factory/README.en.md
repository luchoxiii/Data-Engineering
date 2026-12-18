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
| **Static `adf_validator.py` + Optional Rust** | Deploying raw ADF JSON unchecked | Catches leaked credentials or weak TLS pre-deploy and accelerates `CWE-1236` quarantine sanitization via `portfolio_fast_core`. |

## ADF Artifacts (`adf/`)

- **Linked Services (`adf/linked_services/`):** `ls_key_vault.json`, `ls_adls_gen2.json`, and `ls_azure_sql.json` using System-Assigned Managed Identity, `encrypt: "mandatory"`, and `trustServerCertificate: false`.
- **Parameterized Datasets (`adf/datasets/`):** `ds_source_sales_csv.json`, `ds_adls_sales_raw.json`, and `ds_azure_sql_stg_sales.json`.
- **Pipeline & Trigger:** `pl_ingest_sales_to_sql.json` (`Validation` → `Copy` → `Copy` with `additionalColumns` → `StoredProcedure` deduplicated `MERGE`) and `tr_daily_sales_ingestion.json`.

## OWASP Security Controls

- **A01 (`CWE-22`):** `validate_adls_path()` + `is_relative_to()` anti-Path Traversal; container-scoped RBAC and `--allow-blob-public-access false` in `setup_azure.ps1`.
- **A02 (`CWE-798`, `CWE-319`):** `adf_validator.py` scans all ADF JSON files to reject hardcoded secrets and weak SQL TLS settings.
- **A03 (`CWE-78`, `CWE-89`, `CWE-1236`):** `[ValidatePattern]` on PowerShell scripts, parameterized SQL, and CSV Formula Injection sanitization.
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` limit, non-root `Containerfile`, and Azurite bound to `127.0.0.1` with `no-new-privileges:true`.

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

## Cloud Deployment & Data Loading (Microsoft Azure: ADLS Gen2 + ADF + Azure SQL)

1. **Authenticate and provision hardened Azure infrastructure (ADLS Gen2 TLS 1.2, RBAC Key Vault, ADF with System-Assigned Managed Identity, and Entra-only Azure SQL):**

   ```powershell
   az login
   .\scripts\setup_azure.ps1 `
     -ResourceGroup "rg-retail-adf-dev" `
     -StorageAccount "stretailadfdev01" `
     -DataFactoryName "adf-retail-dev-01" `
     -KeyVaultName "kv-retail-adf-dev" `
     -SqlServerName "sql-retail-adf-dev" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

2. **Upload landing CSVs to ADLS Gen2 (`landing/sales`) using Entra ID (`--auth-mode login`):**

   ```powershell
   az storage fs directory create `
     --name "landing/sales" `
     --file-system datalake `
     --account-name "stretailadfdev01" `
     --auth-mode login

   az storage fs file upload `
     --source "data/source/sales_daily.csv" `
     --path "landing/sales/sales_daily.csv" `
     --file-system datalake `
     --account-name "stretailadfdev01" `
     --auth-mode login `
     --overwrite
   ```

3. **Initialize Azure SQL Database schema and grant least-privilege access to ADF's Managed Identity:**

   ```powershell
   sqlcmd -S "sql-retail-adf-dev.database.windows.net" -d "sqldb-retail-dw" `
     --authentication-method=ActiveDirectoryDefault `
     -i sql/01_schema_azure_sql.sql
   ```

   ```sql
   CREATE USER [adf-retail-dev-01] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [adf-retail-dev-01];
   ALTER ROLE db_datawriter ADD MEMBER [adf-retail-dev-01];
   GRANT EXECUTE ON SCHEMA::adf TO [adf-retail-dev-01];
   ```

4. **Validate and deploy declarative ADF artifacts (`adf/`) automatically via Azure CLI:**

   ```powershell
   adf-pipeline --validate-adf

   .\scripts\deploy_adf_artifacts.ps1 `
     -ResourceGroup "rg-retail-adf-dev" `
     -DataFactoryName "adf-retail-dev-01" `
     -StorageAccount "stretailadfdev01" `
     -KeyVaultName "kv-retail-adf-dev" `
     -SqlServerFqdn "sql-retail-adf-dev.database.windows.net" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

5. **Trigger a parameterized pipeline run (JSON format required by Azure CLI) and clean up afterwards:**

   ```powershell
   $params = '{"targetContainer":"datalake","sourceFolderPath":"landing/sales","sourceFileName":"sales_daily.csv","processingDate":"2025-02-28"}'
   az datafactory pipeline create-run `
     --resource-group "rg-retail-adf-dev" `
     --factory-name "adf-retail-dev-01" `
     --name "pl_ingest_sales_to_sql" `
     --parameters $params

   # Remove all resources when finished
   .\scripts\cleanup_azure.ps1 -ResourceGroup "rg-retail-adf-dev"
   ```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
