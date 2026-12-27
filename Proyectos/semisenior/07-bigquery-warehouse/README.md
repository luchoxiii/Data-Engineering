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

## Integración y Aceleración con Rust

El motor analítico local (`src/bq_warehouse/local_engine.py`) integra el crate nativo compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)) a través de `src/bq_warehouse/sanitize.py` —biblioteca `cdylib` en Rust puro sin dependencias externas cargada vía `ctypes`— para acelerar hashing PII, sanitización `CWE-1236` y generación de claves subrogadas dimensionales.

| Módulo consumidor | Funciones Rust (`portfolio_fast_core`) | Uso en el pipeline | Fallback automático |
| :--- | :--- | :--- | :--- |
| `src/bq_warehouse/sanitize.py` (usado por `local_engine.py`) | `surrogate_key_rs` | `surrogate_key(*parts)` para `customer_sk`, `product_sk`, `order_sk` y claves diarias con **paridad byte-a-byte** frente a `dbt/macros/surrogate_key.sql` (`TO_HEX(SHA256(CONCAT(..., '\|', ...)))` y sentinela `_null_`) | Python puro (`hashlib.sha256` con unión por `\|` y sentinela `_null_`) |
| `src/bq_warehouse/sanitize.py` (usado por `local_engine.py`) | `hash_pii_email_rs` | `hash_pii_email()` para pseudonimización `SHA-256` determinística en `dim_customers.email_hash` | Python puro (`hashlib.sha256` sobre `strip().lower()`) |
| `src/bq_warehouse/sanitize.py` (usado por `local_engine.py`) | `sanitize_csv_value_rs` | `sanitize_csv_value()` en exportación de cuarentena CSV (`OWASP CWE-1236`) | Python puro sin dependencias externas (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Compilación e instalación opcional del acelerador nativo

Si `portfolio_fast_core` no está instalado en el entorno, `src/bq_warehouse/sanitize.py` recurre automáticamente al fallback en Python puro manteniendo paridad byte-a-byte con los modelos `dbt` en BigQuery. Para habilitar la aceleración nativa en Rust:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 07-bigquery-warehouse)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y ejecución de `cargo test`.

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

## Despliegue y carga en la nube (Multi-Cloud: GCP Nativo + Equivalentes Portátiles en AWS y Microsoft Azure)

> **Cobertura nativa vs. portátil:** Este proyecto incluye **adaptadores, scripts y SQL nativos para Google Cloud Platform** (`scripts/setup_bigquery.ps1`, `scripts/setup_bigquery.sh`, `scripts/cleanup_bigquery.ps1`, `src/bq_warehouse/bigquery_loader.py`, `dbt/profiles.yml` con `dbt-bigquery` y `sql/01_bigquery_datasets_and_iam.sql`). Los modelos `dbt/` en capas (`Raw → Staging → Intermediate → Marts`) y el diseño dimensional pueden portarse a **AWS (Redshift / Athena + S3)** y **Microsoft Azure (Synapse / Fabric Warehouse + ADLS Gen2)** cambiando el adaptador dbt (`dbt-redshift` / `dbt-athena` / `dbt-synapse` / `dbt-fabric`) y ajustando funciones específicas de dialecto (`SAFE_CAST` → `TRY_CAST`, `TO_HEX(SHA256(...))` → `SHA2(..., 256)` / `HASHBYTES('SHA2_256', ...)`).

### Matriz de equivalencias Multi-Cloud

| Capa / Capacidad | Google Cloud Platform (GCP — **Nativo**) | Amazon Web Services (AWS — **Portátil**) | Microsoft Azure (**Portátil**) |
| :--- | :--- | :--- | :--- |
| **Storage / Landing Raw** | Google Cloud Storage (`gs://<BUCKET>/raw/`) con PAP + UBLA | Amazon S3 (`s3://<BUCKET>/raw/`) con SSE-S3 y Block Public Access | ADLS Gen2 (`abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/`) con HNS |
| **Motor Warehouse / ELT** | **Google BigQuery** (`raw_retail`, `staging_retail`, `marts_retail`) + **`dbt-bigquery`** | **Amazon Redshift Serverless** (`dbt-redshift`) o **Amazon Athena** (`dbt-athena-community`) | **Azure Synapse Dedicated/Serverless** (`dbt-synapse`) o **Microsoft Fabric Data Warehouse** (`dbt-fabric`) |
| **Capa BI / Serving** | **Looker Studio** (`dashboards/looker_studio_spec.md`, `sql/02_looker_studio_queries.sql`) | **Amazon QuickSight** conectado a `marts_retail` | **Microsoft Power BI** (DirectQuery / Direct Lake sobre `marts_retail`) |
| **Secretos e Identidad (IAM)** | OAuth / ADC (`gcloud auth application-default login`) + Workload Identity + Service Account `sa-bq-dbt-warehouse` + Secret Manager | IAM Role / OIDC + Redshift IAM Auth + AWS Secrets Manager | Microsoft Entra ID Managed Identity (`authentication: CLI` / `ActiveDirectoryMSI`) + Azure Key Vault |
| **Monitoreo y Costos (FinOps)** | `maximum_bytes_billed` (`dbt/profiles.yml`) + BigQuery `INFORMATION_SCHEMA.JOBS` + Cloud Monitoring | Redshift Query Monitoring Rules (QMR) / Athena Workgroup byte limits + CloudWatch | Synapse Query Store / Workload Management + Azure Monitor / Cost Management |

---

### Integración en Google Cloud Platform (GCP)

**Soporte nativo integrado en el repositorio** (`scripts/setup_bigquery.{ps1,sh}`, `src/bq_warehouse/bigquery_loader.py`, `dbt/profiles.yml`, `sql/01_bigquery_datasets_and_iam.sql`, `sql/02_looker_studio_queries.sql`).

1. **Aprovisionar bucket GCS, datasets BigQuery (`raw_retail`, `staging_retail`, `marts_retail`) y Service Account de mínimo privilegio:**

   ```powershell
   gcloud auth login
   .\scripts\setup_bigquery.ps1 -ProjectId "<PROJECT_ID>" -BucketName "<BUCKET>" -Location "US"
   ```

   *(En Linux/macOS: `./scripts/setup_bigquery.sh <PROJECT_ID> <BUCKET> US`)*

2. **Autenticarse con Application Default Credentials (OAuth / ADC, sin claves JSON; en CI/CD usar Workload Identity Federation) e instalar el extra `bigquery`:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   pip install -e ".[bigquery]"
   ```

3. **Subir los archivos fuente (`data/source/*.csv`) a Cloud Storage y cargar el dataset `raw_retail` en BigQuery:**

   Opción A — usando el cargador Python integrado (`EXECUTION_MODE=bigquery` respeta `BQ_LOCATION`, asegura gobernanza/retención y carga las 3 tablas `STRING`):

   ```powershell
   $env:EXECUTION_MODE = "bigquery"
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:GCS_BUCKET_NAME = "<BUCKET>"
   $env:BQ_LOCATION = "US"   # o EU, southamerica-east1, northamerica-northeast1
   bq-warehouse --json-summary
   ```

   Opción B — manualmente con `gcloud storage` y `bq load` (pasando siempre `--location=$env:BQ_LOCATION`):

   ```powershell
   $env:BQ_LOCATION = "US"
   gcloud storage cp data/source/customers.csv "gs://<BUCKET>/raw/customers/"
   gcloud storage cp data/source/products.csv "gs://<BUCKET>/raw/products/"
   gcloud storage cp data/source/orders_batch_*.csv "gs://<BUCKET>/raw/orders/"

   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="customer_id:STRING,full_name:STRING,email:STRING,country:STRING,segment:STRING,signup_date:STRING" `
     "<PROJECT_ID>:raw_retail.raw_customers" "gs://<BUCKET>/raw/customers/customers.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="product_id:STRING,product_name:STRING,category:STRING,brand:STRING,unit_cost:STRING,list_price:STRING" `
     "<PROJECT_ID>:raw_retail.raw_products" "gs://<BUCKET>/raw/products/products.csv"
   bq load --location=$env:BQ_LOCATION --source_format=CSV --skip_leading_rows=1 --replace `
     --schema="order_id:STRING,order_date:STRING,customer_id:STRING,product_id:STRING,channel:STRING,status:STRING,quantity:STRING,unit_price:STRING,discount_pct:STRING,updated_at:STRING" `
     "<PROJECT_ID>:raw_retail.raw_orders" "gs://<BUCKET>/raw/orders/orders_batch_*.csv"
   ```

4. **Compilar, ejecutar y probar los modelos `dbt` contra BigQuery (y aplicar permisos granulares BI de `sql/01_bigquery_datasets_and_iam.sql`):**

   ```powershell
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:BQ_LOCATION = "US"
   $env:DBT_PROFILES_DIR = "$PWD\dbt"

   dbt debug --project-dir dbt --profiles-dir dbt
   dbt source freshness --project-dir dbt --profiles-dir dbt --target dev
   dbt compile --project-dir dbt --profiles-dir dbt --target dev
   dbt run --project-dir dbt --profiles-dir dbt --target dev
   dbt test --project-dir dbt --profiles-dir dbt --target dev
   dbt docs generate --project-dir dbt --profiles-dir dbt --target dev
   ```

5. **Conectar Looker Studio, consultar KPIs y limpiar al terminar:**
   Seguir `dashboards/looker_studio_spec.md` conectando Looker Studio a `marts_retail.mart_daily_kpis` y `marts_retail.vw_customer_ltv_masked`, validar con `sql/02_looker_studio_queries.sql` y limpiar con:

   ```powershell
   .\scripts\cleanup_bigquery.ps1 -ProjectId "<PROJECT_ID>" -BucketName "<BUCKET>"
   ```

---

### Integración en AWS

**Equivalente portátil:** reutiliza los CSV de `data/source/`, el diseño DAG `dbt/` (`stg_*` → `int_orders_enriched` → `dim_*`/`fct_orders`/`mart_*`) y la estrategia incremental `MERGE` sobre **Amazon S3 + Redshift Serverless (o Amazon Athena)**.

1. **Autenticación IAM / SSO y aprovisionamiento de S3 Landing privado:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   aws s3 cp data/source/customers.csv "s3://<BUCKET>/raw/customers/" --sse AES256
   aws s3 cp data/source/products.csv "s3://<BUCKET>/raw/products/" --sse AES256
   aws s3 cp data/source/ "s3://<BUCKET>/raw/orders/" --recursive --exclude "*" --include "orders_batch_*.csv" --sse AES256
   ```

2. **Aprovisionar Redshift Serverless (o Athena Workgroup) + secretos en AWS Secrets Manager:**

   ```powershell
   aws redshift-serverless create-namespace --namespace-name "retail-dw-ns" --db-name "retail_dw" `
     --default-iam-role-arn "arn:aws:iam::<ACCOUNT_ID>:role/<REDSHIFT_S3_ROLE>" --region <AWS_REGION>
   aws redshift-serverless create-workgroup --workgroup-name "retail-dw-wg" --namespace-name "retail-dw-ns" `
     --base-capacity 8 --publicly-accessible false --region <AWS_REGION>
   ```

3. **Cargar la zona Raw en Redshift desde S3 usando IAM Role (`COPY`, sin claves estáticas):**

   ```sql
   CREATE SCHEMA IF NOT EXISTS raw_retail;
   COPY raw_retail.raw_orders
   FROM 's3://<BUCKET>/raw/orders/'
   IAM_ROLE 'arn:aws:iam::<ACCOUNT_ID>:role/<REDSHIFT_S3_ROLE>'
   FORMAT AS CSV IGNOREHEADER 1 REGION '<AWS_REGION>';
   ```

4. **Ejecutar el proyecto `dbt/` portado con `dbt-redshift` (o `dbt-athena-community`):**

   ```powershell
   pip install dbt-redshift
   # Definir un profile `type: redshift` con `method: iam` (sin password hardcodeado)
   # y adaptar `SAFE_CAST` -> `TRY_CAST` y `TO_HEX(SHA256(email))` -> `SHA2(email, 256)` en dbt/models/staging/
   dbt run --project-dir dbt --profiles-dir <AWS_PROFILES_DIR> --target dev
   dbt test --project-dir dbt --profiles-dir <AWS_PROFILES_DIR> --target dev
   ```

   *(En **Amazon Athena**, crear tablas externas Glue apuntando a `s3://<BUCKET>/raw/` y usar `dbt-athena-community` con `table_type: iceberg` para soportar `incremental_strategy: merge` en `fct_orders`.)*

---

### Integración en Microsoft Azure

**Equivalente portátil:** reutiliza los CSV de `data/source/` y la arquitectura por capas `dbt/` sobre **ADLS Gen2 + Azure Synapse Analytics (o Microsoft Fabric Data Warehouse)** con autenticación Entra ID.

1. **Autenticación con Microsoft Entra ID (`az login` / Managed Identity) y carga a ADLS Gen2:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "datalake" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/customers.csv" --path "raw/customers/customers.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/products.csv" --path "raw/products/products.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/orders_batch_1.csv" --path "raw/orders/orders_batch_1.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/source/orders_batch_2.csv" --path "raw/orders/orders_batch_2.csv" --auth-mode login --overwrite
   ```

2. **Ingestar `raw_retail` en Azure Synapse / Fabric Warehouse vía `COPY INTO` con Managed Identity (y almacenar configuración en Azure Key Vault):**

   ```sql
   COPY INTO raw_retail.raw_orders
   FROM 'https://<STORAGE_ACCOUNT>.dfs.core.windows.net/datalake/raw/orders/'
   WITH (FILE_TYPE = 'CSV', FIRSTROW = 2, CREDENTIAL = (IDENTITY = 'Managed Identity'));
   ```

3. **Ejecutar el proyecto `dbt/` portado con `dbt-synapse` o `dbt-fabric` (autenticación Entra ID `CLI` / `ActiveDirectoryMSI`):**

   ```powershell
   pip install dbt-fabric   # o: pip install dbt-synapse
   # Configurar profile `authentication: CLI` (desarrollo) o `ActiveDirectoryMSI` (CI/CD / producción)
   # y adaptar `SAFE_CAST` -> `TRY_CAST` y `TO_HEX(SHA256(email))` -> `LOWER(CONVERT(VARCHAR(64), HASHBYTES('SHA2_256', email), 2))`
   dbt run --project-dir dbt --profiles-dir <AZURE_PROFILES_DIR> --target dev
   dbt test --project-dir dbt --profiles-dir <AZURE_PROFILES_DIR> --target dev
   ```

4. **Consumo BI y gobierno:** exponer `marts_retail.mart_daily_kpis` y la vista enmascarada `vw_customer_ltv_masked` hacia **Power BI** (con Dynamic Data Masking de Synapse/Fabric y gobierno en Microsoft Purview).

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
