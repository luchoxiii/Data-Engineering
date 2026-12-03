# 04. Data Warehouse Minorista (Esquema Estrella)

> **Idioma / Language:** **Español** | [English](README.en.md)

Data Warehouse analítico para ventas minoristas modelado en **Esquema Estrella (Star Schema)** con claves sustitutas (`*_sk`), cargas incrementales controladas por watermark (`etl_watermarks`), enmascaramiento de PII (`SHA-256`), controles **OWASP**, vistas listas para **Power BI** y soporte para **Podman** y **Docker**.

## Modelo Dimensional (Diagrama ER)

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

## Controles de seguridad OWASP incluidos

- **A02 (Cryptographic Failures & PII):** sin contraseñas hardcodeadas (`POSTGRES_PASSWORD` requerido por entorno), `field(repr=False)` en `PostgresConfig`, `make_conninfo` con `sslmode`, y seudonimización `SHA-256` de correos en `dim_customer.email_hash`.
- **A03 (Injection):** SQL 100% parametrizado y sanitización contra **CSV Formula Injection** (`CWE-1236`) al exportar cuarentena.
- **A04 / A05 (DoS & Container Security):** límite `MAX_INPUT_FILE_MB`, contenedor no-root (`appuser`, UID `10001`), y PostgreSQL publicado solo en `127.0.0.1` con `no-new-privileges:true`.

## Instalación

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

## Ejecución

### Opción A — Modo local rápido (SQLite con Foreign Keys activas)

```powershell
retail-dw --show-kpis
```

### Opción B — PostgreSQL con Podman o Docker

```powershell
# Levantar PostgreSQL 16 con esquema estrella inicializado automáticamente
podman compose up -d          # o: docker compose up -d

# Ejecutar ETL incremental contra PostgreSQL
retail-dw --backend postgres --show-kpis
```

### Carga incremental por lotes

```powershell
# 1. Primer lote (enero)
retail-dw --sales-file data/operational/sales_2025_01.csv --show-kpis

# 2. Segundo lote (febrero — solo carga registros posteriores al último watermark)
retail-dw --sales-file data/operational/sales_2025_01.csv --sales-file data/operational/sales_2025_02.csv --show-kpis
```

## Conexión con Power BI

1. En Power BI Desktop seleccionar **Obtener datos → PostgreSQL** (`localhost:5432`, base `retail_dw`).
2. Importar la vista desnormalizada `dw.vw_sales_bi` (o las tablas `dw.fact_sales` y `dw.dim_*` manteniendo las relaciones por `*_sk`).
3. Medidas DAX sugeridas:
   - `Ventas Netas = SUM(vw_sales_bi[net_amount])`
   - `Ticket Promedio = AVERAGE(vw_sales_bi[net_amount])`
   - `Margen % = DIVIDE(SUM(vw_sales_bi[margin_amount]), [Ventas Netas], 0)`

## Pruebas (funcionales + OWASP)

```powershell
pytest -v
```
