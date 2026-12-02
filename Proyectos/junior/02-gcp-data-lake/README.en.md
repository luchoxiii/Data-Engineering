# 02. Basic Data Lake on GCP

> **Language:** [Español](README.md) | **English**

Reproducible **Google Cloud Platform** Data Lake that lands original CSV and JSON files in a `raw/` zone, validates and converts them into **Hive-partitioned Snappy Parquet** using **PyArrow** in a `processed/` zone, and exposes them in **BigQuery** as both a Hive-partitioned external table and a partitioned/clustered native table.

Includes `STORAGE_MODE=local` to emulate bucket zones locally at zero cost, plus **Podman/Docker** and **OWASP** security controls.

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

### Google Cloud mode (GCS + BigQuery)

```powershell
.\scripts\setup_gcp.ps1 -ProjectId "your-gcp-project" -BucketName "your-unique-bucket"
gcloud auth application-default login
gcp-datalake --storage-mode gcs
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
