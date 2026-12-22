# 07. Data Warehouse Avanzado en BigQuery con dbt y Looker Studio

> **Idioma / Language:** **Español** | [English](README.en.md)

Data Warehouse analítico escalable diseñado para **Google BigQuery** y **dbt (`dbt-bigquery`)**, organizado en capas **Raw → Staging → Intermediate → Marts** con tabla de hechos **incremental (`MERGE`) particionada por fecha y clusterizada**, tests de calidad + unit tests dbt, capa semántica para **Looker Studio**, controles de seguridad **OWASP** y soporte para **Podman y Docker**.

Incluye tanto el **proyecto `dbt/` productivo completo para BigQuery** como un **motor analítico local (`src/bq_warehouse/`)** con SQLite + Parquet particionado y un validador estático de DAG/SQL/OWASP para desarrollar y probar el flujo completo sin costos ni credenciales de GCP.

## Tipo de arquitectura

- **Patrón:** **Modern Data Stack / ELT Dimensional por Capas en BigQuery (`Raw → Staging → Intermediate → Marts`)** orquestado declarativamente con **dbt**, hechos **incrementales (`MERGE`) particionados/clusterizados** y capa BI para **Looker Studio**.
- **Por qué esta arquitectura:** empuja las transformaciones al motor columnar serverless de BigQuery evitando cuellos de botella en memoria, garantiza calidad y linaje versionado vía `dbt test` + DAG declarativo, y minimiza bytes escaneados mediante *partition pruning* (`order_date`) y *clustering* (`country`, `category`, `channel`).

## Arquitectura y linaje DAG

```mermaid
flowchart LR
    A["CSV en Cloud Storage (gs://.../raw/)"] --> B["BigQuery raw_retail\n(raw_customers, raw_products, raw_orders)"]
    B --> C["dbt Staging (VIEW)\nstg_customers (SHA-256 PII)\nstg_products · stg_orders"]
    C --> D["dbt Intermediate (VIEW)\nint_orders_enriched"]
    D --> E["dbt Marts (TABLE / INCREMENTAL MERGE)\ndim_customers · dim_products\nfct_orders (Partición DATE + Cluster)"]
    E --> F["dbt BI Marts\nmart_daily_kpis · mart_customer_ltv"]
    F --> G["Looker Studio\n(dashboards/looker_studio_spec.md)"]
```

## Estructura del proyecto

```text
07-bigquery-warehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · pyproject.toml · requirements*.txt
├── dashboards/              # looker_studio_spec.md
├── dbt/                     # dbt_project.yml, profiles.yml, models/{staging,intermediate,marts}, tests/
├── scripts/                 # setup_bigquery.{ps1,sh}, cleanup_bigquery.{ps1,sh}
├── sql/                     # 01_bigquery_tables.sql, 02_looker_studio_queries.sql
├── src/bq_warehouse/        # config, logger, sanitize, bigquery_loader, local_engine, dbt_validator, pipeline
└── tests/                   # Validador DAG/SQL dbt, MERGE incremental, gobernanza y OWASP
```

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **ELT en BigQuery + dbt declarativo** | Transformaciones en memoria con Pandas | Aprovecha el motor columnar serverless de BigQuery con linaje versionado, documentación automática (`dbt docs`) y pruebas declarativas (`dbt test`). |
| **Hechos incrementales (`MERGE`) particionados + clusterizados** | Reconstruir `fct_orders` completo cada día | Reduce drásticamente bytes escaneados mediante *partition pruning* (`order_date`) y *clustering* (`country, category, channel`). |
| **Guardrail `maximum_bytes_billed` + OAuth/ADC** | Consultas sin tope de costo ni JSON keys locales | Previene sorpresas de facturación FinOps en GCP y elimina credenciales estáticas en `dbt/profiles.yml`. |
| **Validador estático `dbt_validator.py` + motor local** | Validar solo en producción contra BigQuery | Detecta `SELECT *`, fugas de secretos y rupturas de DAG antes de tocar GCP. |

## Resumen de Limpieza Automática y Optimizaciones SQL (BigQuery + dbt)

- **Limpieza automática (`staging/`):** recorte de espacios (`TRIM`), conversión segura (`SAFE_CAST`, `SAFE.PARSE_DATE`, `SAFE.PARSE_TIMESTAMP`, `COALESCE`), deduplicación determinística con `QUALIFY ROW_NUMBER()`, filtrado de valores inválidos (`quantity > 0`, `unit_price > 0`, `0 <= discount_pct <= 100`) y pseudonimización de PII (`TO_HEX(SHA256(email))`).
- **Optimizaciones SQL (`bigquery-sql`):**
  - **Column Pruning:** selección explícita de columnas en todos los modelos (cero `SELECT *`).
  - **Estrategia de materialización:** `VIEW` en capas livianas (`staging`, `intermediate`), `TABLE` clusterizada en dimensiones y marts agregados, e `INCREMENTAL` (`incremental_strategy='merge'`) con watermark `updated_at` en `fct_orders`.
  - **Particionamiento y Clustering:** partición diaria por `order_date` + clustering por `country, category, channel` en `fct_orders` y `channel, category` en `mart_daily_kpis`.
  - **Protección de costos:** `maximum_bytes_billed` configurado en `dbt/profiles.yml` (`1 GB` en `dev`, `10 GB` en `prod`) y `SAFE_DIVIDE` para evitar errores de división por cero.

## Controles de seguridad OWASP incluidos

- **A01 (`CWE-22`):** `safe_subpath()` y `validate_run_id()` bloquean Path Traversal; permisos IAM acotados por dataset (`raw_retail` solo lectura para dbt, `marts_retail` solo lectura para Looker Studio) y `--public-access-prevention` en Cloud Storage.
- **A02 (`CWE-798`, PII):** `dbt/profiles.yml` usa `method: oauth` (ADC, cero archivos JSON de clave); `dbt_validator.py` detecta claves privadas o `keyfile_json`; emails hasheados con `SHA-256` y enmascarados en cuarentena.
- **A03 (`CWE-20`, `CWE-78`, `CWE-1236`):** validación regex de identificadores GCP/BigQuery, `[ValidatePattern]` en scripts PowerShell/Bash y sanitización anti-CSV Formula Injection (incluyendo espacios previos).
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` y `Containerfile` no-root (`appuser`, UID `10001`).

## Instalación y ejecución local (sin costo GCP)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validar proyecto dbt-bigquery (DAG, tests, optimizaciones SQL y OWASP)
bq-warehouse --validate-dbt --export-dag

# 2. Lote 1 (crea dimensiones, hechos iniciales, marts y Parquet particionado)
bq-warehouse --batch-file data/source/orders_batch_1.csv --show-kpis --json-summary

# 3. Lote 2 incremental (actualiza BQ-2025-0002 vía MERGE + inserta febrero + reconcilia)
bq-warehouse --batch-file data/source/orders_batch_2.csv --show-kpis --json-summary
```

## Despliegue y carga en la nube (Google Cloud Platform: GCS + BigQuery + dbt + Looker Studio)

1. **Aprovisionar bucket GCS, datasets BigQuery (`raw_retail`, `staging_retail`, `marts_retail`) y Service Account de mínimo privilegio:**

   ```powershell
   gcloud auth login
   .\scripts\setup_bigquery.ps1 -ProjectId "tu-proyecto-gcp" -BucketName "tu-bucket-bq-warehouse"
   ```

   *(En Linux/macOS: `./scripts/setup_bigquery.sh tu-proyecto-gcp tu-bucket-bq-warehouse`)*

2. **Autenticarse con Application Default Credentials (OAuth / ADC, sin claves JSON) e instalar el extra `bigquery`:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "tu-proyecto-gcp"
   pip install -e ".[bigquery]"
   ```

3. **Subir los archivos fuente a Cloud Storage y cargar el dataset `raw_retail` en BigQuery:**

   Opción A — usando el cargador Python integrado (`EXECUTION_MODE=bigquery` respeta `BQ_LOCATION`, crea el dataset gobernado y carga las 3 tablas `STRING`):

   ```powershell
   $env:EXECUTION_MODE = "bigquery"
   $env:GCP_PROJECT_ID = "tu-proyecto-gcp"
   $env:GCS_BUCKET_NAME = "tu-bucket-bq-warehouse"
   $env:BQ_LOCATION = "US"   # o EU, southamerica-east1, northamerica-northeast1
   bq-warehouse --json-summary
   ```

   Opción B — manualmente con `gcloud storage` y `bq load` (pasando siempre `--location=$env:BQ_LOCATION`):

   ```powershell
   $env:BQ_LOCATION = "US"
   gcloud storage cp data/source/customers.csv "gs://tu-bucket-bq-warehouse/raw/customers/"
   gcloud storage cp data/source/products.csv "gs://tu-bucket-bq-warehouse/raw/products/"
   gcloud storage cp data/source/orders_batch_*.csv "gs://tu-bucket-bq-warehouse/raw/orders/"

   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="customer_id:STRING,full_name:STRING,email:STRING,country:STRING,segment:STRING,signup_date:STRING" `
     "tu-proyecto-gcp:raw_retail.raw_customers" "gs://tu-bucket-bq-warehouse/raw/customers/customers.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="product_id:STRING,product_name:STRING,category:STRING,brand:STRING,unit_cost:STRING,list_price:STRING" `
     "tu-proyecto-gcp:raw_retail.raw_products" "gs://tu-bucket-bq-warehouse/raw/products/products.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="order_id:STRING,order_date:STRING,customer_id:STRING,product_id:STRING,channel:STRING,status:STRING,quantity:STRING,unit_price:STRING,discount_pct:STRING,updated_at:STRING" `
     "tu-proyecto-gcp:raw_retail.raw_orders" "gs://tu-bucket-bq-warehouse/raw/orders/orders_batch_*.csv"
   ```

4. **Compilar, ejecutar y probar los modelos `dbt` contra BigQuery:**

   ```powershell
   $env:GCP_PROJECT_ID = "tu-proyecto-gcp"
   $env:BQ_LOCATION = "US"
   $env:DBT_PROFILES_DIR = "$PWD\dbt"

   dbt debug --project-dir dbt --profiles-dir dbt
   dbt source freshness --project-dir dbt --profiles-dir dbt --target dev
   dbt compile --project-dir dbt --profiles-dir dbt --target dev
   dbt run --project-dir dbt --profiles-dir dbt --target dev
   dbt test --project-dir dbt --profiles-dir dbt --target dev
   dbt docs generate --project-dir dbt --profiles-dir dbt --target dev
   ```

5. **Conectar Looker Studio y consultar KPIs:**
   Seguir la guía en `dashboards/looker_studio_spec.md` conectando Looker Studio al dataset `marts_retail` (`mart_daily_kpis` y `mart_customer_ltv`) y validar con `sql/02_looker_studio_queries.sql`.

6. **Limpieza total al finalizar las pruebas:**

   ```powershell
   .\scripts\cleanup_bigquery.ps1 -ProjectId "tu-proyecto-gcp" -BucketName "tu-bucket-bq-warehouse"
   ```

## Ejecución en contenedor (Podman o Docker)

```powershell
# Con Podman
podman build -t bq-warehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" bq-warehouse:latest --show-kpis --json-summary

# Con Docker
docker build -t bq-warehouse:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" bq-warehouse:latest --show-kpis --json-summary
```

## Pruebas (validador dbt, motor incremental y suite OWASP)

```powershell
pytest -v
```

## Costos estimados en GCP

- **BigQuery:** la capa gratuita cubre **10 GB de almacenamiento/mes** y **1 TB de consultas/mes**, por lo que este portafolio opera a **\$0 USD/mes** con el guardrail `maximum_bytes_billed` en `dbt/profiles.yml`.
- **Cloud Storage:** ~\$0.020/GB-mes (dentro del nivel Always Free para datasets pequeños).
- **Looker Studio:** gratuito para dashboards estándar conectados a BigQuery.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
