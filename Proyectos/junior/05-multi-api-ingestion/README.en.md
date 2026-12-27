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

## Rust Integration & Native Acceleration

- **Current status:** this hub is an **HTTP/REST network I/O-bound** workload running in **pure Python** (`src/multi_api/http_client.py` on `httpx` + stdlib `json`, rate-limited per external endpoint) and **does not currently import `portfolio_fast_core`**.
- **Optional Rust ecosystem integration:**
  - **`orjson` (Rust):** for high-volume REST payloads, JSON parsing and `payload_json` serialization can be accelerated with `orjson` while preserving a transparent stdlib `json` fallback.
  - **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)): if extending this hub with batch CSV quarantine sanitization (`sanitize_csv_batch`) or PII hashing (`hash_pii_batch`), you can build and install the shared Rust crate while keeping an automatic zero-dependency pure-Python fallback:

```powershell
# 1. Build the shared Rust crate in release mode (from 05-multi-api-ingestion root)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copy the compiled library (Windows .dll; see rust_core/README.md for Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Install into the project virtual environment
pip install --no-deps --no-build-isolation ../../../rust_core
```

See [rust_core/README.md](../../../rust_core/README.md) for Linux/macOS build steps and the full exported function catalog.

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

## Cloud Deployment & Data Loading (Multi-Cloud Guide: AWS, Azure & GCP)

This ingestion hub includes **native adapters** in `src/multi_api/config.py` and `src/multi_api/storage.py` for **Managed PostgreSQL (`STORAGE_BACKEND=postgres` with enforced TLS and automatic `/cloudsql/...` detection)** across all 3 clouds **and native Google Cloud BigQuery (`ENABLE_BIGQUERY=true`, optional extra `pip install -e ".[bigquery]"`)**, while preserving the fail-closed SSRF allowlist (`ALLOWED_API_HOSTS`, OWASP A10).

> **Repository Support Model:**
> - **Native (PostgreSQL + `Containerfile`):** AWS RDS for PostgreSQL, Azure Database for PostgreSQL Flexible Server, and GCP Cloud SQL for PostgreSQL.
> - **Native (Serverless Warehouse on GCP):** direct load to Google Cloud BigQuery (`ENABLE_BIGQUERY=true` → `<GCP_PROJECT_ID>.<BQ_DATASET>.unified_api_metrics`).
> - **Portable Archival/Quarantine:** ship JSON run summaries (`--json-summary`) and quarantine exports (`data/quarantine/`) to S3 / ADLS Gen2 / GCS.

### Multi-Cloud Service Mapping Table

| Multi-API Hub Layer | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **JSON Archival & Quarantine** | Amazon S3 (`s3://<BUCKET>/multi-api/quarantine/`) | ADLS Gen2 (`datalake/multi-api/quarantine/`) | Cloud Storage (`gs://<BUCKET>/multi-api/quarantine/`) |
| **Scheduled Compute & Orchestration** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Target Database / Warehouse** | Amazon RDS for PostgreSQL (native) | Azure Database for PostgreSQL Flexible Server (native) | Cloud SQL for PostgreSQL + **BigQuery (native)** |
| **Secrets (`POSTGRES_PASSWORD`, `*_API_KEY`) & IAM** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observability & Run Audit** | CloudWatch Logs + `--json-summary` + `api_hub.ingestion_runs` | Azure Monitor / Log Analytics + `api_hub.ingestion_runs` | Cloud Logging + `api_hub.ingestion_runs` + BigQuery Jobs |

### Shared TLS & Anti-SSRF Configuration (All 3 Clouds)

```env
STORAGE_BACKEND=postgres
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=multi_api_db
POSTGRES_USER=api_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com
# Optional for commercial API plans (inject via Secret Manager / Key Vault):
# WEATHER_API_KEY=<secret>
# FX_API_KEY=<secret>
# CATALOG_API_KEY=<secret>
```

---

### AWS Integration

1. **IAM / OIDC auth and AWS Secrets Manager setup:**

   ```bash
   aws sts get-caller-identity

   aws secretsmanager create-secret --name "multi-api/postgres-password" --secret-string "<STRONG_DB_PASSWORD>" --region "<REGION>"
   # Optional for private API keys:
   aws secretsmanager create-secret --name "multi-api/weather-api-key" --secret-string "<OPTIONAL_API_KEY>" --region "<REGION>"
   ```

2. **Push `Containerfile` to ECR and initialize `api_hub` on Amazon RDS for PostgreSQL:**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/multi-api-ingest:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/multi-api-ingest:latest"

   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export STORAGE_BACKEND=postgres
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id multi-api/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   ```

3. **Scheduled ECS Fargate execution & SQL Bulkhead audit:**

   ```bash
   aws ecs run-task \
     --cluster "<ECS_CLUSTER>" \
     --launch-type FARGATE \
     --task-definition multi-api-ingest-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region "<REGION>"

   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/02_analytics_queries.sql
   ```

   *(Networking note: allow outbound HTTPS 443 to `ALLOWED_API_HOSTS` via NAT Gateway; the HTTP client blocks `169.254.169.254` IMDS endpoints by design per OWASP A10.)*

---

### Microsoft Azure Integration

1. **Entra ID auth (`az login`), Key Vault secrets, and ACR image build:**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az keyvault secret set --vault-name "<KEY_VAULT>" --name "multi-api-pg-password" --value "<STRONG_DB_PASSWORD>"
   az acr build --registry "<ACR_NAME>" --image multi-api-ingest:latest --file Containerfile .
   ```

2. **Initialize `sql/01_schema_postgres.sql` and ingest into Azure Database for PostgreSQL:**

   ```bash
   export STORAGE_BACKEND=postgres
   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name multi-api-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/02_analytics_queries.sql
   ```

3. **Deploy a scheduled Azure Container Apps Job (Managed Identity + Key Vault):**

   ```bash
   az containerapp job create \
     --name multi-api-ingest-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 */6 * * *" \
     --image "<ACR_NAME>.azurecr.io/multi-api-ingest:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/multi-api-pg-password,identityref:system" \
     --env-vars "STORAGE_BACKEND=postgres" "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_PORT=5432" "POSTGRES_DB=multi_api_db" "POSTGRES_USER=api_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass" "ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com" \
     --args "--backend" "postgres" "--strict" "--json-summary"

   az containerapp job start --name multi-api-ingest-job --resource-group "<RESOURCE_GROUP>"
   ```

---

### Google Cloud Platform (GCP) Integration *(Native Cloud SQL + BigQuery)*

#### Option A — Direct Load into Google Cloud BigQuery *(Native via `ENABLE_BIGQUERY=true`)*

1. Install the optional BigQuery extra and authenticate via ADC:

   ```powershell
   pip install -e ".[bigquery]"
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   ```

2. Create the BigQuery dataset (`unified_api_metrics` is auto-created/appended):

   ```powershell
   bq mk --dataset --location=US "<PROJECT_ID>:multi_api_ingestion"
   ```

3. Enable BigQuery in `.env`, run ingestion, and verify row counts:

   ```env
   ENABLE_BIGQUERY=true
   GCP_PROJECT_ID=<PROJECT_ID>
   BQ_DATASET=multi_api_ingestion
   BQ_TABLE=unified_api_metrics
   BQ_LOCATION=US
   ```

   ```powershell
   multi-api-ingest --strict --json-summary
   bq query --use_legacy_sql=false "SELECT source_api, COUNT(*) AS rows FROM `<PROJECT_ID>.multi_api_ingestion.unified_api_metrics` GROUP BY source_api"
   ```

#### Option B — Cloud Run Job + Cloud SQL for PostgreSQL (with optional dual-write to BigQuery)

```bash
printf '%s' "<STRONG_DB_PASSWORD>" | gcloud secrets create multi-api-pg-password --data-file=-
gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/multi-api-ingest:latest" .

gcloud run jobs deploy multi-api-ingest-job \
  --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/multi-api-ingest:latest" \
  --region="<REGION>" \
  --service-account="sa-multi-api@<PROJECT_ID>.iam.gserviceaccount.com" \
  --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
  --set-env-vars="STORAGE_BACKEND=postgres,POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_PORT=5432,POSTGRES_DB=multi_api_db,POSTGRES_USER=api_user,ENABLE_BIGQUERY=true,GCP_PROJECT_ID=<PROJECT_ID>,BQ_DATASET=multi_api_ingestion,BQ_TABLE=unified_api_metrics,ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com" \
  --set-secrets="POSTGRES_PASSWORD=multi-api-pg-password:latest" \
  --args="--backend,postgres,--strict,--json-summary"

gcloud run jobs execute multi-api-ingest-job --region="<REGION>"
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
