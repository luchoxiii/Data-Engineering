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

## Cloud Deployment & Data Loading (Azure Databricks, AWS Databricks & GCP Databricks + Unity Catalog)

The bundle [databricks.yml](databricks.yml) supports all 3 clouds natively via **Unity Catalog Shared Access Mode (`USER_ISOLATION`)**, portable **Unity Catalog Volumes** (`/Volumes/<catalog>/bronze/landing`), and cloud-specific targets (`dev-azure`, `dev-aws`, `dev-gcp`, `prod-azure`, `prod-aws`, `prod-gcp`) with zero hardcoded URLs or secrets.

1. **Initialize Unity Catalog (catalog, schemas, Volumes, base Delta tables, `SET MASK`, and RBAC):**
   Run `lakehouse-etl --validate-governance` locally first, then execute `sql/01_unity_catalog_governance.sql` on a **Databricks SQL Warehouse** (if your metastore requires catalog-level storage, add `MANAGED LOCATION` to `CREATE CATALOG` using `abfss://` on Azure, `s3://` on AWS, or `gs://` on GCP).

2. **Authenticate the Databricks CLI via OAuth for your target cloud (no static `dapi...` PATs):**

   ```powershell
   # Azure Databricks:
   databricks auth login --host "https://adb-<workspace-id>.<rand>.azuredatabricks.net"
   # AWS Databricks:
   databricks auth login --host "https://<deployment>.cloud.databricks.com"
   # GCP Databricks:
   databricks auth login --host "https://<deployment>.gcp.databricks.com"
   ```

3. **Upload landing CSV batches (portable Unity Catalog Volume approach — identical on Azure, AWS, and GCP):**

   ```powershell
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite
   ```

   *(Cloud External Location alternative via `--var="landing_path=..."`:*
   - *Azure ADLS Gen2:* `az storage fs file upload --auth-mode login ...` and `--var="landing_path=abfss://datalake@<storage>.dfs.core.windows.net/landing/orders"`
   - *AWS S3:* `aws s3 cp data/landing/ s3://<bucket>/landing/orders/ --recursive --sse AES256` and `--var="landing_path=s3://<bucket>/landing/orders"` *(Unity Catalog requires `s3://`, not `s3a://`)*
   - *GCP GCS:* `gcloud storage cp data/landing/*.csv gs://<bucket>/landing/orders/` and `--var="landing_path=gs://<bucket>/landing/orders"`*)*

4. **Validate, deploy, and run the Medallion workflow on your target cloud:**

   ```powershell
   # Azure Databricks (Standard_DS3_v2 + azure_attributes)
   databricks bundle validate -t dev-azure
   databricks bundle deploy -t dev-azure
   databricks bundle run medallion_retail_job -t dev-azure

   # AWS Databricks (m5d.large + aws_attributes)
   databricks bundle validate -t dev-aws
   databricks bundle deploy -t dev-aws
   databricks bundle run medallion_retail_job -t dev-aws

   # GCP Databricks (n2-standard-4 + gcp_attributes)
   databricks bundle validate -t dev-gcp
   databricks bundle deploy -t dev-gcp
   databricks bundle run medallion_retail_job -t dev-gcp
   ```

   *(For production, target `-t prod-azure`, `-t prod-aws`, or `-t prod-gcp`; run the Job as a Service Principal in `etl_service_principals` so `02_silver_cleaning.py` hashes unmasked Bronze emails.)*

5. **Query Gold marts (`daily_sales_summary` & `category_performance`) and Time Travel:**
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

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
