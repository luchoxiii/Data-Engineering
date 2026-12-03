# 04. Retail Data Warehouse (Star Schema)

> **Language:** [Español](README.md) | **English**

Analytical retail Data Warehouse modeled as a **Star Schema** with surrogate keys (`*_sk`), watermark-driven incremental loads (`etl_watermarks`), SHA-256 PII pseudonymization, **Power BI**-ready views, **OWASP** hardening, and **Podman / Docker** support.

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

Connect Power BI Desktop to PostgreSQL (`localhost:5432`, database `retail_dw`), import `dw.vw_sales_bi` (or `dw.fact_sales` + `dw.dim_*` linked by `*_sk`), and track Net Revenue, Average Ticket, and Margin %.
