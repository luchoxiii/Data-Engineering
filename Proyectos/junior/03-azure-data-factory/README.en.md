# 03. Azure Data Factory Integration

> **Language:** [Español](README.md) | **English**

Parameterized data integration pipeline using **Azure Data Factory (ADF)**, **Azure Data Lake Storage Gen2 (ADLS Gen2)**, and **Azure SQL Database**, built with **OWASP** security controls (Managed Identity, Key Vault, TLS 1.2, automated ADF secret/TLS validator) and local emulation compatible with **Podman** and **Docker** (Azurite).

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
