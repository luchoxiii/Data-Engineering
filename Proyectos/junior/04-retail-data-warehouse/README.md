# 04. Data Warehouse Minorista (Esquema Estrella)

> **Idioma / Language:** **Español** | [English](README.en.md)

Data Warehouse analítico para ventas minoristas modelado en **Esquema Estrella (Star Schema)** con claves sustitutas (`*_sk`), cargas incrementales controladas por watermark (`etl_watermarks`), enmascaramiento de PII (`SHA-256`), controles **OWASP**, vistas listas para **Power BI** y soporte para **Podman** y **Docker**.

## Tipo de arquitectura

- **Patrón:** **Data Warehouse Dimensional — Esquema Estrella (Kimball Star Schema)** con claves sustitutas (`*_sk`), **cargas incrementales por Watermark** y capa semántica mediante vistas BI (`vw_sales_bi`).
- **Por qué esta arquitectura:** optimiza consultas OLAP (agregaciones, joins simples de 1 salto entre hechos y dimensiones, KPIs en Power BI) frente a modelos 3NF operacionales, preservando integridad referencial y evitando reprocesar históricos completos en cada corrida.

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

## Flujo de ingesta incremental por Watermark

```mermaid
flowchart LR
    A["CSV Operacionales\n(products · customers · stores · sales)"] --> B["Validación + SHA-256 PII\n(transform.py)"]
    B -->|Inválidos| Q["Cuarentena CWE-1236"]
    B -->|Válidos| C["UPSERT Dimensiones\ndim_date · dim_product · dim_customer · dim_store"]
    C --> D["Filtro Watermark\nsource_updated_at > dw.etl_watermarks"]
    D --> E["Resolución Surrogate Keys (*_sk)\n+ UPSERT fact_sales"]
    E --> F["Actualización Watermark\n+ Vista BI dw.vw_sales_bi"]
```

## Estructura del proyecto

```text
04-retail-data-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── sql/                     # 01_star_schema_postgres.sql, 02_bi_views_and_queries.sql
├── src/retail_dw/           # config, logger, transform, warehouse, pipeline
└── tests/                   # Esquema estrella, watermark incremental, PII SHA-256 y OWASP
```

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Kimball Star Schema con Surrogate Keys (`*_sk`)** | Modelo 3NF normalizado para BI | Reduce joins a 1 salto (`fact_sales` → `dim_*`), desacopla claves analíticas de IDs operacionales y acelera DAX/Power BI. |
| **Watermark incremental (`dw.etl_watermarks`)** | Recarga completa (`TRUNCATE + LOAD`) | Procesa únicamente registros con `source_updated_at` nuevo o modificado, escalando mejor en costos y ventana de carga. |
| **Pseudonimización `SHA-256` en `dim_customer.email_hash`** | Guardar correos en texto claro en el DW | Cumple privacidad/GDPR permitiendo conteos de clientes únicos y cohortes sin exponer PII a usuarios BI. |
| **Dual Backend (`SQLite` / `PostgreSQL 16`)** | Solo PostgreSQL en la nube | Permite pruebas determinísticas inmediatas con llaves foráneas activas y despliegue productivo sin cambiar el modelo. |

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

1. En Power BI Desktop seleccionar **Obtener datos → PostgreSQL** (`localhost:5432` o el host cloud, base `retail_dw`).
2. Importar la vista desnormalizada `dw.vw_sales_bi` (o las tablas `dw.fact_sales` y `dw.dim_*` manteniendo las relaciones por `*_sk`).
3. Medidas DAX sugeridas:
   - `Ventas Netas = SUM(vw_sales_bi[net_amount])`
   - `Ticket Promedio = AVERAGE(vw_sales_bi[net_amount])`
   - `Margen % = DIVIDE(SUM(vw_sales_bi[margin_amount]), [Ventas Netas], 0)`

## Despliegue y carga en la nube (PostgreSQL administrado + Power BI Service)

Este Data Warehouse puede desplegarse directamente sobre **AWS RDS for PostgreSQL**, **GCP Cloud SQL** o **Azure Database for PostgreSQL**:

1. **Configurar `.env` apuntando al PostgreSQL administrado con TLS obligatorio:**

   ```env
   DB_BACKEND=postgres
   POSTGRES_HOST=tu-instancia-dw.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=retail_dw
   POSTGRES_USER=dw_etl_user
   POSTGRES_PASSWORD=<secreto-gestionado>
   POSTGRES_SSLMODE=verify-full
   POSTGRES_CONNECT_TIMEOUT=15
   ```

2. **Crear el esquema estrella y las vistas semánticas en la base cloud:**

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/01_star_schema_postgres.sql
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/02_bi_views_and_queries.sql
   ```

3. **Ejecutar cargas incrementales (respetando `dw.etl_watermarks`) hacia la nube:**

   ```powershell
   # Carga inicial de dimensiones + hechos de enero
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis

   # Siguiente lote incremental (solo inserta/actualiza registros posteriores al watermark)
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis
   ```

   También puede ejecutarse en contenedor no-root (`Containerfile`) desde Cloud Run Jobs, AWS ECS o Azure Container Apps:

   ```powershell
   podman build -t retail-dw:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-dw:latest --backend postgres --show-kpis
   ```

4. **Publicar en Power BI Service:** conectar contra `dw.vw_sales_bi` con TLS habilitado y programar actualizaciones automáticas (*Scheduled Refresh*) sincronizadas con la corrida incremental.

## Pruebas (funcionales + OWASP)

```powershell
pytest -v
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
