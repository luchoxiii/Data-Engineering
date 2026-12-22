# 07. Advanced BigQuery Data Warehouse with dbt & Looker Studio

> **Language:** [Español](README.md) | **English**

Scalable analytical Data Warehouse targeting **Google BigQuery** and **dbt (`dbt-bigquery`)**, structured in **Raw → Staging → Intermediate → Marts** layers with a **date-partitioned, clustered incremental (`MERGE`) fact table**, dbt schema + singular + unit tests, a **Looker Studio** semantic layer, **OWASP** security hardening, and **Podman / Docker** support.

Includes both the **production `dbt/` project for BigQuery** and a **locally runnable analytical engine (`src/bq_warehouse/`)** powered by SQLite + Hive-partitioned Parquet plus a static dbt DAG/SQL/OWASP validator so every transformation, incremental merge, and quality gate runs locally at zero cloud cost.

## Architecture Pattern

- **Pattern:** **Modern Data Stack / Layered Dimensional ELT on BigQuery (`Raw → Staging → Intermediate → Marts`)** orchestrated declaratively via **dbt**, with **Partitioned & Clustered Incremental `MERGE` Facts** feeding **Looker Studio**.
- **Why this pattern:** pushes all transformations down into BigQuery's serverless columnar engine, enforces versioned lineage and automated quality gates (`dbt test`), and minimizes scanned bytes through date partition pruning (`order_date`) and clustering (`country`, `category`, `channel`).

## Architecture & DAG Lineage

```mermaid
flowchart LR
    A["CSV in Cloud Storage (gs://.../raw/)"] --> B["BigQuery raw_retail\n(raw_customers, raw_products, raw_orders)"]
    B --> C["dbt Staging (VIEW)\nstg_customers (SHA-256 PII)\nstg_products · stg_orders"]
    C --> D["dbt Intermediate (VIEW)\nint_orders_enriched"]
    D --> E["dbt Marts (TABLE / INCREMENTAL MERGE)\ndim_customers · dim_products\nfct_orders (DATE Partition + Cluster)"]
    E --> F["dbt BI Marts\nmart_daily_kpis · mart_customer_ltv"]
    F --> G["Looker Studio\n(dashboards/looker_studio_spec.md)"]
```

## Project Structure

```text
07-bigquery-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · pyproject.toml · requirements*.txt
├── dashboards/              # looker_studio_spec.md
├── dbt/                     # dbt_project.yml, profiles.yml, models/{staging,intermediate,marts}, tests/
├── scripts/                 # setup_bigquery.{ps1,sh}, cleanup_bigquery.{ps1,sh}
├── sql/                     # 01_bigquery_tables.sql, 02_looker_studio_queries.sql
├── src/bq_warehouse/        # config, logger, sanitize, bigquery_loader, local_engine, dbt_validator, pipeline
└── tests/                   # dbt DAG/SQL validator, incremental MERGE, governance & OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **BigQuery ELT + Declarative dbt** | In-memory Python/Pandas transformations | Pushes compute into BigQuery's serverless columnar engine with versioned lineage, auto-generated docs, and declarative `dbt test` gates. |
| **Partitioned & Clustered Incremental `MERGE` Facts** | Daily full-table rebuild of `fct_orders` | Cuts scanned bytes via `DATE` partition pruning (`order_date`) and clustering (`country, category, channel`). |
| **`maximum_bytes_billed` FinOps Guardrail + OAuth/ADC** | Uncapped queries & local SA JSON keys | Prevents accidental BigQuery bill spikes and eliminates static service-account key files in `dbt/profiles.yml`. |
| **Static `dbt_validator.py` + Local Mirror Engine** | Testing exclusively against live BigQuery | Catches `SELECT *`, secret leaks, and DAG regressions in CI at \$0 cloud cost. |

## Automatic Cleaning & BigQuery SQL Optimizations

- **Automatic Cleaning (`staging/`):** whitespace `TRIM`, `SAFE_CAST` / `SAFE.PARSE_DATE` / `SAFE.PARSE_TIMESTAMP` / `COALESCE`, deterministic `QUALIFY ROW_NUMBER()` deduplication, domain validation (`quantity > 0`, `unit_price > 0`, `0 <= discount_pct <= 100`), and `SHA-256` email pseudonymization.
- **BigQuery SQL Optimizations:** explicit column pruning (zero `SELECT *`), lightweight `VIEW` staging/intermediate layers, partitioned + clustered `TABLE` / `INCREMENTAL` (`merge`) marts, `SAFE_DIVIDE`, and `maximum_bytes_billed` cost guardrails in `dbt/profiles.yml`.

## OWASP Security Controls

- **A01 (`CWE-22`):** `safe_subpath()` and `validate_run_id()` prevent Path Traversal; dataset-scoped IAM (`raw_retail` read-only for dbt, `marts_retail` read-only for Looker Studio) and GCS `--public-access-prevention`.
- **A02 (`CWE-798`, PII):** `dbt/profiles.yml` enforces `method: oauth` (ADC, zero local JSON keys); `dbt_validator.py` blocks private keys / `keyfile_json`; customer emails are hashed (`SHA-256`) and masked in quarantine.
- **A03 / A04 / A05:** regex validation on GCP identifiers and provisioning scripts (`[ValidatePattern]`), leading-space-aware CSV Formula Injection sanitization (`CWE-1236`), `MAX_INPUT_FILE_MB` limit, and non-root `Containerfile` (`appuser`, UID `10001`).

## Setup & Local Execution (Zero Cloud Cost)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validate dbt project (DAG, tests, BigQuery SQL optimizations & OWASP)
bq-warehouse --validate-dbt --export-dag

# 2. Run Batch 1 (initial dimensions, facts, BI marts & Hive-partitioned Parquet)
bq-warehouse --batch-file data/source/orders_batch_1.csv --show-kpis --json-summary

# 3. Run Batch 2 incrementally (updates BQ-2025-0002 via MERGE + adds February + reconciles)
bq-warehouse --batch-file data/source/orders_batch_2.csv --show-kpis --json-summary

# 4. Run full test suite (dbt validator, incremental warehouse & OWASP)
pytest -v
```

## Cloud Deployment & Data Loading (GCP: GCS + BigQuery + dbt + Looker Studio)

1. **Provision GCS bucket, BigQuery datasets (`raw_retail`, `staging_retail`, `marts_retail`), and least-privilege Service Account:**

   ```powershell
   gcloud auth login
   .\scripts\setup_bigquery.ps1 -ProjectId "your-gcp-project" -BucketName "your-bq-warehouse-bucket"
   ```

   *(On Linux/macOS: `./scripts/setup_bigquery.sh your-gcp-project your-bq-warehouse-bucket`)*

2. **Authenticate via Application Default Credentials (OAuth / ADC) and install BigQuery/dbt extras:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "your-gcp-project"
   pip install -e ".[bigquery]"
   ```

3. **Upload CSVs to Cloud Storage and load `raw_retail` tables in BigQuery:**

   Option A — using the built-in Python GCS→BigQuery loader (`EXECUTION_MODE=bigquery` honors `BQ_LOCATION`, ensures dataset labels/retention, and loads all 3 `STRING` tables):

   ```powershell
   $env:EXECUTION_MODE = "bigquery"
   $env:GCP_PROJECT_ID = "your-gcp-project"
   $env:GCS_BUCKET_NAME = "your-bq-warehouse-bucket"
   $env:BQ_LOCATION = "US"   # or EU, southamerica-east1, northamerica-northeast1
   bq-warehouse --json-summary
   ```

   Option B — manually via `gcloud storage` and `bq load` (always passing `--location=$env:BQ_LOCATION`):

   ```powershell
   $env:BQ_LOCATION = "US"
   gcloud storage cp data/source/customers.csv "gs://your-bq-warehouse-bucket/raw/customers/"
   gcloud storage cp data/source/products.csv "gs://your-bq-warehouse-bucket/raw/products/"
   gcloud storage cp data/source/orders_batch_*.csv "gs://your-bq-warehouse-bucket/raw/orders/"

   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="customer_id:STRING,full_name:STRING,email:STRING,country:STRING,segment:STRING,signup_date:STRING" `
     "your-gcp-project:raw_retail.raw_customers" "gs://your-bq-warehouse-bucket/raw/customers/customers.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="product_id:STRING,product_name:STRING,category:STRING,brand:STRING,unit_cost:STRING,list_price:STRING" `
     "your-gcp-project:raw_retail.raw_products" "gs://your-bq-warehouse-bucket/raw/products/products.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="order_id:STRING,order_date:STRING,customer_id:STRING,product_id:STRING,channel:STRING,status:STRING,quantity:STRING,unit_price:STRING,discount_pct:STRING,updated_at:STRING" `
     "your-gcp-project:raw_retail.raw_orders" "gs://your-bq-warehouse-bucket/raw/orders/orders_batch_*.csv"
   ```

4. **Compile, run, test, and document the `dbt` pipeline against BigQuery:**

   ```powershell
   $env:GCP_PROJECT_ID = "your-gcp-project"
   $env:BQ_LOCATION = "US"
   $env:DBT_PROFILES_DIR = "$PWD\dbt"

   dbt debug --project-dir dbt --profiles-dir dbt
   dbt source freshness --project-dir dbt --profiles-dir dbt --target dev
   dbt compile --project-dir dbt --profiles-dir dbt --target dev
   dbt run --project-dir dbt --profiles-dir dbt --target dev
   dbt test --project-dir dbt --profiles-dir dbt --target dev
   dbt docs generate --project-dir dbt --profiles-dir dbt --target dev
   ```

5. **Connect Looker Studio & clean up afterwards:**
   Follow `dashboards/looker_studio_spec.md` using `marts_retail` (`mart_daily_kpis` & `mart_customer_ltv`), verify KPIs with `sql/02_looker_studio_queries.sql`, and remove resources when done:

   ```powershell
   .\scripts\cleanup_bigquery.ps1 -ProjectId "your-gcp-project" -BucketName "your-bq-warehouse-bucket"
   ```

## Container Execution (Podman or Docker)

```powershell
podman build -t bq-warehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" bq-warehouse:latest --show-kpis --json-summary
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
