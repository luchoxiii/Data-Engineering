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

## Cloud Deployment & Data Loading (GCP: GCS + BigQuery)

1. **Provision GCP resources** (GCS bucket with public-access prevention, BigQuery dataset, and least-privilege Service Account):

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp.ps1 -ProjectId "your-gcp-project" -BucketName "your-unique-bucket"
   ```

   *(On Linux/macOS: `./scripts/setup_gcp.sh your-gcp-project your-unique-bucket`)*

2. **Authenticate using Application Default Credentials (ADC)** (preferred over downloadable JSON keys):

   ```powershell
   gcloud auth application-default login
   gcloud config set project "your-gcp-project"
   ```

3. **Configure `.env` for GCP:**

   ```env
   STORAGE_MODE=gcs
   GCP_PROJECT_ID=your-gcp-project
   GCP_LOCATION=US
   GCS_BUCKET_NAME=your-unique-bucket
   BQ_DATASET=retail_datalake
   ```

4. **Upload raw files, write Hive-partitioned Parquet, and load into BigQuery:**

   `gcp-datalake` uploads `data/source/*.{csv,json}` to `gs://<GCS_BUCKET_NAME>/raw/orders/ingestion_date=YYYY-MM-DD/`, converts valid rows to Snappy Parquet under `processed/orders/`, and refreshes both `orders_external` (Hive-partitioned) and `orders_processed` (partitioned/clustered native table):

   ```powershell
   gcp-datalake --storage-mode gcs --ingestion-date 2025-02-28
   ```

   *(Optional manual raw upload: `gcloud storage cp data/source/* gs://your-unique-bucket/raw/orders/ingestion_date=2025-02-28/`.)*

5. **Verify GCS partitions and run BigQuery analytics:**

   ```powershell
   gcloud storage ls -r "gs://your-unique-bucket/processed/orders/"
   (Get-Content sql/02_analytics_queries.sql -Raw).Replace('${GCP_PROJECT_ID}', 'your-gcp-project') | bq query --use_legacy_sql=false --project_id="your-gcp-project" --location="US"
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
