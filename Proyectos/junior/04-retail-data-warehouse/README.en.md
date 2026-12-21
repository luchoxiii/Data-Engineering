# 04. Retail Data Warehouse (Star Schema)

> **Language:** [Español](README.md) | **English**

Analytical retail Data Warehouse modeled as a **Star Schema** with surrogate keys (`*_sk`), watermark-driven incremental loads (`etl_watermarks`), SHA-256 PII pseudonymization, **Power BI**-ready views, **OWASP** hardening, and **Podman / Docker** support.

## Architecture Pattern

- **Pattern:** **Dimensional Data Warehouse — Kimball Star Schema** with surrogate keys (`*_sk`), **Watermark-driven Incremental Loads**, and a semantic BI view layer (`vw_sales_bi`).
- **Why this pattern:** optimizes OLAP analytical queries (single-hop star joins, fast aggregations, Power BI metrics) over normalized OLTP schemas while enforcing referential integrity and incremental throughput.

## Dimensional Model (ER Diagram)

```mermaid
erDiagram
    DIM_DATE ||--o{ FACT_SALES : date_sk
    DIM_PRODUCT ||--o{ FACT_SALES : product_sk
    DIM_CUSTOMER ||--o{ FACT_SALES : customer_sk
    DIM_STORE ||--o{ FACT_SALES : store_sk

    DIM_DATE {
        int date_sk PK
        date full_date
        int year
        int quarter
        int month
        boolean is_weekend
    }
    DIM_PRODUCT {
        int product_sk PK
        string product_id UK
        string product_name
        string category
        string brand
        decimal unit_cost
    }
    DIM_CUSTOMER {
        int customer_sk PK
        string customer_id UK
        string full_name
        string email_hash
        string segment
        string city
    }
    DIM_STORE {
        int store_sk PK
        string store_id UK
        string store_name
        string region
        string store_type
    }
    FACT_SALES {
        bigint sales_sk PK
        string sale_id UK
        int date_sk FK
        int product_sk FK
        int customer_sk FK
        int store_sk FK
        int quantity
        decimal unit_price
        decimal discount_pct
        decimal gross_amount
        decimal net_amount
        decimal cost_amount
        decimal margin_amount
        timestamp source_updated_at
    }
```

## Watermark-Driven Incremental Ingestion Flow

```mermaid
flowchart LR
    A["Operational CSVs\n(products · customers · stores · sales)"] --> B["Validation + SHA-256 PII\n(transform.py)"]
    B -->|Invalid| Q["CWE-1236 Quarantine"]
    B -->|Valid| C["Dimension UPSERTs\ndim_date · dim_product · dim_customer · dim_store"]
    C --> D["Watermark Filter\nsource_updated_at > dw.etl_watermarks"]
    D --> E["Surrogate Key Resolution (*_sk)\n+ fact_sales UPSERT"]
    E --> F["Watermark Advance\n+ BI View dw.vw_sales_bi"]
```

## Project Structure

```text
04-retail-data-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── sql/                     # 01_star_schema_postgres.sql, 02_bi_views_and_queries.sql
├── src/retail_dw/           # config, logger, transform, warehouse, pipeline
└── tests/                   # Star schema, watermark incremental loads, SHA-256 PII & OWASP tests
```

## Architectural Decisions (ADR & Trade-Offs)

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Kimball Star Schema with Surrogate Keys (`*_sk`)** | Normalized 3NF OLTP schema for BI | Keeps BI queries to single-hop joins (`fact_sales` → `dim_*`), insulates warehouse keys from source IDs, and speeds up Power BI/DAX. |
| **Incremental Watermark (`dw.etl_watermarks`)** | Full-table `TRUNCATE + LOAD` | Processes only rows with newer `source_updated_at`, reducing load windows and cloud I/O costs. |
| **`SHA-256` Pseudonymization (`dim_customer.email_hash`)** | Plaintext customer emails in DW | Preserves GDPR privacy while still enabling distinct customer & cohort analytics for BI consumers. |
| **Dual Backend (`SQLite` / `PostgreSQL 16`)** | Cloud-only PostgreSQL | Supports instant local tests with foreign keys enabled and zero-friction production promotion. |

## OWASP Security Controls

- **A02 (Secrets, TLS & PII):** zero hardcoded passwords, `field(repr=False)`, `make_conninfo` with `sslmode`, and deterministic `SHA-256` hashing of customer emails into `dim_customer.email_hash`.
- **A03 (Injection):** static dialect-specific parameterized SQL (Bandit `B608` clean) and CSV Formula Injection sanitization (`CWE-1236`) on quarantine CSVs.
- **A04 / A05 (DoS & Container Security):** `MAX_INPUT_FILE_MB` limit, `VARCHAR` length guards, non-root `Containerfile` (`appuser`), and PostgreSQL bound to `127.0.0.1` with `no-new-privileges:true`.

## Setup & Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# Option A: fast local SQLite mode (with foreign keys enabled)
retail-dw --show-kpis

# Option B: PostgreSQL with Podman or Docker
podman compose up -d          # or: docker compose up -d
retail-dw --backend postgres --show-kpis

# Run functional + OWASP security tests
pytest -v
```

## Power BI Integration

Connect Power BI Desktop to PostgreSQL (`localhost:5432` or your cloud host, database `retail_dw`), import `dw.vw_sales_bi` (or `dw.fact_sales` + `dw.dim_*` linked by `*_sk`), and track Net Revenue, Average Ticket, and Margin %.

## Cloud Deployment & Data Loading (Managed PostgreSQL + Power BI Service)

Deploy this Star Schema directly on **AWS RDS for PostgreSQL**, **GCP Cloud SQL**, or **Azure Database for PostgreSQL**:

1. **Configure `.env` (or cloud secrets) with TLS enabled:**

   ```env
   DB_BACKEND=postgres
   POSTGRES_HOST=your-dw-instance.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=retail_dw
   POSTGRES_USER=dw_etl_user
   POSTGRES_PASSWORD=<managed-secret>
   POSTGRES_SSLMODE=verify-full
   POSTGRES_CONNECT_TIMEOUT=15
   ```

2. **Initialize the Star Schema and BI semantic views on your cloud database:**

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/01_star_schema_postgres.sql
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/02_bi_views_and_queries.sql
   ```

3. **Run watermark-driven incremental batch loads:**

   ```powershell
   # Initial load (dimensions + January sales)
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis

   # Incremental load (only processes rows newer than dw.etl_watermarks)
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis
   ```

   Or run as a hardened non-root container (`Containerfile`) in Cloud Run Jobs, AWS ECS, or Azure Container Apps:

   ```powershell
   podman build -t retail-dw:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-dw:latest --backend postgres --show-kpis
   ```

4. **Publish to Power BI Service:** point your dataset to `dw.vw_sales_bi` over TLS and configure Scheduled Refresh aligned with your incremental load schedule.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
