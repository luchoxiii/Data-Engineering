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

## Unity Catalog Governance (`sql/01_unity_catalog_governance.sql`)

| Role / Principal | `bronze` | `silver` | `gold` | PII Masking |
| :--- | :---: | :---: | :---: | :--- |
| `data_engineers` | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Full SHA-256 hash |
| `data_analysts` | No access | `SELECT` | `SELECT` | Masked (`mask_email_hash`) |
| `bi_service_principal` | No access | No access | `SELECT` | Aggregated metrics only |

## OWASP Security Controls

- **A01 (`CWE-22`):** `safe_table_path()` prevents Path Traversal on Delta table paths; schema-scoped least-privilege RBAC in Unity Catalog.
- **A02 (PII & Secrets):** customer emails pseudonymized via `SHA-256` in Silver (and masked in quarantine); `validate_governance_artifacts()` rejects leaked Databricks `dapi...` tokens or storage account keys.
- **A03 (`CWE-20`, `CWE-1236`):** strict Unity Catalog identifier regexes and leading-space-aware CSV Formula Injection sanitization.
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` and `MAX_FIELD_LENGTHS` guards; non-root `Containerfile` (`appuser`, UID `10001`).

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

## Cloud Deployment & Data Loading (Azure Databricks + ADLS Gen2 + Unity Catalog)

1. **Upload landing CSV batches to ADLS Gen2 (`landing/orders`) using Entra ID (`--auth-mode login`):**

   ```powershell
   az login
   az storage fs directory create `
     --name "landing/orders" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login

   az storage fs file upload `
     --source "data/landing/retail_orders_batch_1.csv" `
     --path "landing/orders/retail_orders_batch_1.csv" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login `
     --overwrite

   az storage fs file upload `
     --source "data/landing/retail_orders_batch_2.csv" `
     --path "landing/orders/retail_orders_batch_2.csv" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login `
     --overwrite
   ```

2. **Initialize Unity Catalog governance (catalog, `bronze`/`silver`/`gold` schemas, RBAC, and `mask_email_hash`):**
   Run `lakehouse-etl --validate-governance` locally first, then execute `sql/01_unity_catalog_governance.sql` on a **Databricks SQL Warehouse** as a Unity Catalog admin.

3. **Authenticate the Databricks CLI via OAuth (avoid static `dapi...` PATs):**

   ```powershell
   databricks auth login --host "https://<your-workspace>.azuredatabricks.net"
   ```

4. **Validate, deploy, and trigger the Medallion workflow via Databricks Asset Bundle (`databricks.yml`):**

   ```powershell
   databricks bundle validate -t dev
   databricks bundle deploy -t dev
   databricks bundle run medallion_retail_job -t dev
   ```

   *(For production, target `-t prod` and pass `--var="adls_landing_path=abfss://datalake@<your-storage>.dfs.core.windows.net/landing/orders"` as needed.)*

5. **Query Gold marts and Time Travel:**
   Run `sql/02_gold_analytics_queries.sql` in Databricks SQL Warehouse to inspect `DESCRIBE HISTORY`, `VERSION AS OF 0`, daily KPIs, and category performance.

## Container Execution (Podman or Docker)

```powershell
# Podman
podman build -t databricks-lakehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary

# Docker
docker build -t databricks-lakehouse:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary
```
