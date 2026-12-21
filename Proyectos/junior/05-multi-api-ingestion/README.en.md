# 05. Multi-API REST Ingestion

> **Language:** [Español](README.md) | **English**

Modular, resilient ingestion system that consumes **three heterogeneous REST endpoints**, normalizes their JSON payloads into a unified data contract (`UnifiedRecord`), isolates failures per API so one outage never blocks other sources, and persists data idempotently into **SQLite (local)**, **PostgreSQL (Podman/Docker)**, and optionally **BigQuery** — hardened against **OWASP Top 10 (including SSRF A10)**.

## Architecture Pattern

- **Pattern:** **Decoupled Multi-Source Ingestion Hub (Fan-In / Adapter Pattern)** with **Fault Isolation (Bulkhead)**, **Canonical Data Contract (`UnifiedRecord`)**, and a **Resilient HTTP Gateway** (fail-closed SSRF guard, rate limiting, `Retry-After`, exponential backoff).
- **Why this pattern:** normalizes heterogeneous REST APIs behind independent adapters so an outage in one upstream endpoint never blocks ingestion from healthy sources.

## Architecture & Data Flow

```mermaid
flowchart LR
    A["API A: Open-Meteo (Weather)"] --> D["ResilientHTTPClient (HTTPS + Fail-Closed SSRF Allowlist + Rate Limit + Retry-After)"]
    B["API B: Frankfurter (FX Rates)"] --> D
    C["API C: DummyJSON (Paginated Catalog)"] --> D
    D --> E["Normalization to Common Contract (UnifiedRecord)"]
    E --> F[("SQLite / PostgreSQL: api_hub.unified_metrics")]
    E --> G[("Per-source Audit: api_hub.ingestion_runs")]
    E -.->|"ENABLE_BIGQUERY=true"| H[("BigQuery: unified_api_metrics")]
```

## Project Structure

```text
05-multi-api-ingestion/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── sql/                     # 01_schema_postgres.sql
├── src/multi_api_ingestion/
│   ├── config.py · logger.py · models.py · http_client.py
│   ├── connectors/          # weather_api.py, fx_rates_api.py, catalog_api.py
│   └── storage.py · pipeline.py
└── tests/                   # HTTP resilience, Bulkhead fault isolation, SSRF A10 & storage tests
```

## Canonical Contract (`UnifiedRecord`) & Architectural Decisions (ADR)

Every heterogeneous connector normalizes JSON payloads into one canonical contract (`source_api`, `entity_key`, `metric_name`, `metric_value`, `unit`, `observed_at_utc`, `ingested_at_utc`, `payload_json`), decoupling storage and analytics from upstream schema changes.

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Adapter Pattern + Canonical `UnifiedRecord`** | Separate bespoke table per API | Adding a new REST source only requires a new connector module with zero changes to `storage.py`, `pipeline.py`, or SQL/BigQuery schemas. |
| **Per-Source Fault Isolation (*Bulkhead*)** | Failing the entire batch on 1 outage | Logs upstream errors in `api_hub.ingestion_runs` while healthy sources complete cleanly (`--strict` enforces non-zero exit when desired). |
| **Centralized Resilient HTTP Gateway + Fail-Closed SSRF** | Ad-hoc `requests.get()` per connector | Enforces HTTPS-only, private/IMDS IP blocking (`169.254.169.254`, `metadata.google.internal`), `Retry-After`, and byte/page limits in one audited place. |
| **Idempotent Multi-Sink Persistence** | Blind appends without natural keys | Natural key `(source_api, entity_key, metric_name, observed_at_utc)` prevents duplicates in SQLite/PostgreSQL and tracks per-source run status. |

## Integrated APIs, Limits & Terms

| Source (`source_api`) | Endpoint | Auth | Pagination / Limits |
| :--- | :--- | :--- | :--- |
| `open_meteo_weather` | `https://api.open-meteo.com/v1/forecast` | None (non-commercial; supports `WEATHER_API_KEY`) | Single call; throttled by `HTTP_MIN_INTERVAL_SECONDS` |
| `frankfurter_fx` | `https://api.frankfurter.dev/v1/latest` | None (ECB rates; supports `FX_API_KEY`) | Single call; daily business updates |
| `dummyjson_catalog` | `https://dummyjson.com/products` | None (public demo API; supports `CATALOG_API_KEY`) | `limit`/`skip` pagination capped by `HTTP_MAX_PAGES` |

## OWASP Security Controls

- **A10 — SSRF (`CWE-918`):** fail-closed `ALLOWED_API_HOSTS` validation, HTTPS-only enforcement, blocking of private/loopback/cloud-metadata IPs (`169.254.169.254`, `127.0.0.1`, `10.x`, `localhost`), rejection of embedded URL credentials, CRLF checks (`CWE-113`), and `follow_redirects=False`.
- **A02 — Secrets & TLS (`CWE-798`, `CWE-532`, `CWE-319`):** zero hardcoded passwords, `field(repr=False)` on credentials, header redaction (`Authorization`/`X-API-Key`), query-string stripping in logs, and `verify=True`.
- **A03 / A04 / A05:** static parameterized SQL (`B608` clean), strict `BigQueryConfig` identifier validation, `HTTP_MAX_RESPONSE_BYTES` and `HTTP_MAX_PAGES` caps, non-root `Containerfile` (`appuser`), and `127.0.0.1` + `no-new-privileges:true` in `docker-compose.yml`.

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# Offline demo mode (no internet or external DB required)
multi-api-ingest --offline-demo --json-summary

# Live APIs to local SQLite
multi-api-ingest --json-summary

# PostgreSQL via Podman or Docker
podman compose up -d          # or: docker compose up -d
multi-api-ingest --backend postgres --json-summary

# Run unit, resilience, fault-isolation & OWASP tests
pytest -v
```

## Cloud Deployment & Data Loading (Managed PostgreSQL & GCP BigQuery)

This ingestion hub loads directly into **Managed PostgreSQL** (AWS RDS / Cloud SQL / Azure PostgreSQL) and/or **Google Cloud BigQuery**:

### Option 1 — Load into Managed PostgreSQL (TLS enforced)

1. Configure `.env` (or managed secrets) keeping an explicit fail-closed SSRF allowlist (`ALLOWED_API_HOSTS`):

   ```env
   STORAGE_BACKEND=postgres
   POSTGRES_HOST=your-instance.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=multi_api_db
   POSTGRES_USER=api_user
   POSTGRES_PASSWORD=<managed-secret>
   POSTGRES_SSLMODE=verify-full
   ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com
   ```

2. Initialize the `api_hub` schema and ingest live APIs (`--strict` exits non-zero if any upstream source fails):

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   ```

### Option 2 — Stream/Batch Load into Google Cloud BigQuery

1. Install the optional BigQuery extra and authenticate via ADC:

   ```powershell
   pip install -e ".[bigquery]"
   gcloud auth application-default login
   gcloud config set project "your-gcp-project"
   ```

2. Create the BigQuery dataset (the destination table is created/appended automatically):

   ```powershell
   bq mk --dataset --location=US "your-gcp-project:multi_api_ingestion"
   ```

3. Enable BigQuery in `.env`, run ingestion, and verify row counts:

   ```env
   ENABLE_BIGQUERY=true
   GCP_PROJECT_ID=your-gcp-project
   BQ_DATASET=multi_api_ingestion
   BQ_TABLE=unified_api_metrics
   ```

   ```powershell
   multi-api-ingest --strict --json-summary
   bq query --use_legacy_sql=false "SELECT source_api, COUNT(*) AS rows FROM ``your-gcp-project.multi_api_ingestion.unified_api_metrics`` GROUP BY source_api"
   ```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
