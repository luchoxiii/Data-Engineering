# 01. Retail Sales ETL Pipeline

> **Language:** [Español](README.md) | **English**

Modular, idempotent ETL pipeline that ingests one or more retail sales CSV files, enforces data quality rules, exports invalid rows to a sanitized quarantine CSV, and loads clean records into **PostgreSQL** with execution audit metrics. Hardened to **OWASP** standards and compatible with both **Podman** and **Docker**.

## Architecture Pattern

- **Pattern:** **Classic Batch ETL (Extract → Transform → Load)** with modular separation of concerns, **Dead-Letter Quarantine**, and **Idempotent UPSERT** loading.
- **Why this pattern:** best suited for small-to-medium CSV batches requiring strict pre-load schema/quality validation, zero-duplicate re-runs, and auditability (`retail.etl_runs`).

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

## Project Structure

```text
01-retail-etl/
├── README.md / README.en.md
├── .env.example
├── Containerfile
├── docker-compose.yml
├── pyproject.toml / requirements.txt
├── sql/
│   ├── 01_schema.sql
│   └── 02_analytics_queries.sql
├── src/retail_etl/
│   ├── config.py · logger.py
│   ├── extract.py · transform.py · load.py · pipeline.py
└── tests/
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Layered ETL (`extract` → `transform` → `load`)** | Single monolithic script | Enables isolated unit testing (`--dry-run` without DB) and reusable quality gates in CI/CD. |
| **Traceable Quarantine (`quarantine_<run_id>.csv`)** | Fail whole batch or silently drop | Prevents single bad rows from blocking sales loads while preserving auditable `rejection_reason` logs with `CWE-1236` sanitization. |
| **`UPSERT` on `transaction_id` + `retail.etl_runs`** | Append-only or `TRUNCATE + LOAD` | Guarantees zero-duplicate retries and backfills while preserving full run lineage. |
| **Optional Rust Acceleration (`portfolio_fast_core`)** | Pure-Python CSV sanitization only | Accelerates high-volume `CWE-1236` sanitization natively with a transparent pure-Python fallback. |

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

> **Local port tip:** if a native PostgreSQL service already occupies `localhost:5432`, set `POSTGRES_PORT=5433` in `.env` before running `podman compose` / `docker compose`.

## Cloud Deployment & Data Loading (Managed PostgreSQL)

This pipeline is cloud-agnostic and loads directly into **AWS RDS for PostgreSQL**, **GCP Cloud SQL for PostgreSQL**, or **Azure Database for PostgreSQL**:

1. **Configure `.env` (or your cloud Secret Manager) with TLS enforced:**

   ```env
   POSTGRES_HOST=your-instance.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=retail_db
   POSTGRES_USER=retail_etl_user
   POSTGRES_PASSWORD=<managed-secret>
   POSTGRES_SSLMODE=verify-full
   POSTGRES_CONNECT_TIMEOUT=15
   ```

   *(Use `POSTGRES_SSLMODE=require` if a custom CA bundle is not mounted on the runner.)*

2. **Initialize the schema in your cloud PostgreSQL instance** (optional — `retail-etl` also applies `sql/01_schema.sql` idempotently):

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql
   ```

3. **Load CSV batches into cloud PostgreSQL** (via CLI, ECS Task, Cloud Run Job, or Azure Container Apps):

   ```powershell
   # Load all CSVs from data/raw/
   retail-etl

   # Or load a single batch idempotently (UPSERT)
   retail-etl --input data/raw/sales_2025_02.csv
   ```

   Or via hardened non-root container (`Containerfile`):

   ```powershell
   podman build -t retail-etl:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-etl:latest
   ```

   **Native GCP execution (Cloud Run Job + Cloud SQL for PostgreSQL):**
   When attaching Cloud SQL via Auth Proxy (`--set-cloudsql-instances`), `DatabaseConfig` automatically detects `/cloudsql/...` Unix sockets (avoiding `sslmode=require` errors over mTLS-proxied Unix sockets) and also supports `POSTGRES_SSLROOTCERT` for `verify-ca`/`verify-full` over Public/Private IP.

4. **Verify run audit (`retail.etl_runs`) and analytical queries:**

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/02_analytics_queries.sql
   ```

### Run analytical queries

```powershell
Get-Content sql/02_analytics_queries.sql | podman exec -i retail_etl_postgres psql -U retail_user -d retail_db
```

### Run tests (unit, integration & OWASP security suite)

```powershell
pytest -v
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
