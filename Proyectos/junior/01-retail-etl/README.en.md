# 01. Retail Sales ETL Pipeline

> **Language:** [Español](README.md) | **English**

Modular, idempotent ETL pipeline that ingests one or more retail sales CSV files, enforces data quality rules, exports invalid rows to a sanitized quarantine CSV, and loads clean records into **PostgreSQL** with execution audit metrics. Hardened to **OWASP** standards and compatible with both **Podman** and **Docker**.

## Architecture & Data Flow

```mermaid
flowchart LR
    A["CSV(s) in data/raw/"] --> B["Extract (extract.py)"]
    B --> C["Transform & Quality (transform.py)"]
    C -->|"Valid + deduplicated rows"| D["Idempotent UPSERT (load.py)"]
    C -->|"Invalid rows + rejection_reason"| E["Sanitized Quarantine CSV (data/quarantine/)"]
    D --> F[("PostgreSQL: retail.sales")]
    D --> G[("PostgreSQL: retail.etl_runs")]
    F --> H["Analytical Queries (sql/02_analytics_queries.sql)"]
```

## Data Quality & Security Controls (OWASP)

- **Header normalization & structural validation:** converts headers to `snake_case`, reads UTF-8 BOM safely, rejects duplicate normalized columns and missing required columns.
- **Validation & Quarantine:** checks mandatory fields, `VARCHAR` length limits, ISO dates, `quantity > 0`, `unit_price > 0`, and `0 <= discount_pct <= 100`. Invalid records are written to `data/quarantine/quarantine_<run_id>.csv` with **CSV Formula Injection** protection (`CWE-1236`).
- **Idempotency:** deduplicates by `transaction_id` within batches and loads via `INSERT ... ON CONFLICT (transaction_id) DO UPDATE`.
- **Secrets & Transport (`OWASP A02`):** zero hardcoded passwords, `field(repr=False)`, `psycopg.conninfo.make_conninfo(...)`, `POSTGRES_SSLMODE`, and `connect_timeout`.
- **Container Hardening (`OWASP A05`):** non-root `appuser` (UID `10001`) in `Containerfile`, loopback `127.0.0.1` binding and `no-new-privileges:true` in `docker-compose.yml`.

## Prerequisites

- Python 3.10+
- **Podman** (`podman compose` / `podman run`) or **Docker** (`docker compose`) for PostgreSQL

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

### Run validation without database (`--dry-run`)

```powershell
retail-etl --dry-run
```

### Run full pipeline against PostgreSQL (Podman or Docker)

```powershell
podman compose up -d          # or: docker compose up -d
retail-etl
```

### Run analytical queries

```powershell
Get-Content sql/02_analytics_queries.sql | podman exec -i retail_etl_postgres psql -U retail_user -d retail_db
```

### Run tests (unit, integration & OWASP security suite)

```powershell
pytest -v
```
