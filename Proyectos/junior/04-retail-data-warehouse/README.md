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

## Integración y Aceleración con Rust

Este proyecto integra el crate nativo compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)) —compilado en Rust puro (`cdylib` sin dependencias externas, cargado vía `ctypes`)— para acelerar tanto la pseudonimización `SHA-256` de correos en `dim_customer` como la sanitización `CWE-1236` de cuarentena CSV.

| Módulo consumidor | Funciones Rust (`portfolio_fast_core`) | Uso en el pipeline | Fallback automático |
| :--- | :--- | :--- | :--- |
| `src/retail_dw/transform.py` | `hash_pii_email_rs`, `hash_pii_batch` | `hash_pii_email()` (unitario) y `prepare_customers()` (hash `SHA-256` en lote multi-hilo para `dim_customer.email_hash`) | Python puro (`hashlib.sha256` sobre texto normalizado con `strip().lower()`) |
| `src/retail_dw/transform.py` | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` (celda) y `save_quarantine()` (sanitización en lote por columna contra CSV Formula Injection) | Python puro sin dependencias externas (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Compilación e instalación opcional del acelerador nativo

Si el binario nativo `portfolio_fast_core` no está instalado en el entorno, `src/retail_dw/transform.py` activa automáticamente el fallback sin dependencias en Python puro con paridad verificada. Para habilitar la aceleración en Rust:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 04-retail-data-warehouse)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y ejecución de `cargo test`.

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

## Despliegue y carga en la nube (Guía Multi-Cloud: AWS, Azure y GCP)

Este Data Warehouse cuenta con **adaptador nativo PostgreSQL (`DB_BACKEND=postgres`)** en `src/retail_dw/config.py` (con soporte TLS `POSTGRES_SSLMODE`, `POSTGRES_SSLROOTCERT`, `statement_timeout`/`lock_timeout` y detección automática de sockets Unix `/cloudsql/...` en GCP), por lo que el esquema estrella (`sql/01_star_schema_postgres.sql`), las vistas semánticas (`sql/02_bi_views_and_queries.sql`) y el contenedor endurecido (`Containerfile`) se despliegan de forma nativa sobre **AWS RDS**, **Azure Database for PostgreSQL** y **GCP Cloud SQL**.

> **Soporte en el repositorio:**
> - **Nativo (PostgreSQL + `Containerfile`):** AWS RDS for PostgreSQL, Azure Database for PostgreSQL Flexible Server y GCP Cloud SQL for PostgreSQL (incluyendo Auth Proxy `/cloudsql/...`).
> - **Integración portable de archivos fuente y BI:** sincronización de CSVs operacionales (`data/operational/*.csv`) desde S3 / ADLS Gen2 / GCS y conexión de **Power BI Service**, **Amazon QuickSight** o **Looker Studio** sobre `dw.vw_sales_bi`.

### Matriz de equivalencias Multi-Cloud

| Capa del Data Warehouse | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Staging CSVs operacionales / Cuarentena** | Amazon S3 (`s3://<BUCKET>/operational/`) | ADLS Gen2 (`datalake/operational/`) | Cloud Storage (`gs://<BUCKET>/operational/`) |
| **Cómputo y Orquestación Incremental** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Motor Data Warehouse (Star Schema)** | Amazon RDS for PostgreSQL (nativo) | Azure Database for PostgreSQL Flexible Server (nativo) | Cloud SQL for PostgreSQL (nativo + Auth Proxy) |
| **Secretos e Identidad (IAM)** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observabilidad y Capa BI** | CloudWatch Logs + `dw.etl_watermarks` + QuickSight / Power BI | Azure Monitor + `dw.etl_watermarks` + Power BI Service | Cloud Logging + `dw.etl_watermarks` + Looker Studio / Power BI |

### Configuración base TLS (común a las 3 nubes)

```env
DB_BACKEND=postgres
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=retail_dw
POSTGRES_USER=dw_etl_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
# Opcional cuando el proveedor requiere CA raíz personalizada:
# POSTGRES_SSLROOTCERT=/ruta/a/ca-bundle.pem
POSTGRES_CONNECT_TIMEOUT=15
OPERATIONAL_DATA_DIR=data/operational
QUARANTINE_DIR=data/quarantine
```

---

### Integración en AWS

1. **Autenticación IAM / OIDC, secreto en Secrets Manager y respaldo de CSVs en S3:**

   ```bash
   aws sts get-caller-identity

   aws secretsmanager create-secret \
     --name "retail-dw/postgres-password" \
     --secret-string "<STRONG_DW_PASSWORD>" \
     --region "<REGION>"

   aws s3 sync data/operational/ "s3://<BUCKET>/retail-dw/operational/" --sse AES256
   ```

2. **Publicar `Containerfile` en ECR e inicializar el esquema estrella en Amazon RDS for PostgreSQL:**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-dw:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-dw:latest"

   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export DB_BACKEND=postgres
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id retail-dw/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_star_schema_postgres.sql
   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/02_bi_views_and_queries.sql
   ```

3. **Ejecutar cargas incrementales (respetando `dw.etl_watermarks`) y orquestar en ECS Fargate:**

   ```bash
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis

   # Corrida serverless programada en ECS Fargate (conectar QuickSight o Power BI sobre dw.vw_sales_bi)
   aws ecs run-task \
     --cluster "<ECS_CLUSTER>" \
     --launch-type FARGATE \
     --task-definition retail-dw-incremental-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region "<REGION>"
   ```

---

### Integración en Microsoft Azure

1. **Autenticación Entra ID (`az login`), Key Vault, ADLS Gen2 y ACR:**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az keyvault secret set --vault-name "<KEY_VAULT>" --name "retail-dw-pg-password" --value "<STRONG_DW_PASSWORD>"
   az acr build --registry "<ACR_NAME>" --image retail-dw:latest --file Containerfile .

   az storage fs directory upload \
     --account-name "<STORAGE_ACCOUNT>" \
     --file-system datalake \
     --source "data/operational" \
     --destination-path "retail-dw/operational" \
     --auth-mode login
   ```

2. **Inicializar esquema estrella y ejecutar carga incremental contra Azure Database for PostgreSQL:**

   ```bash
   export DB_BACKEND=postgres
   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name retail-dw-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/01_star_schema_postgres.sql
   psql "host=$POSTGRES_HOST port=5432 dbname=retail_dw user=dw_etl_user sslmode=require" -f sql/02_bi_views_and_queries.sql
   retail-dw --backend postgres --sales-file data/operational/sales_2025_01.csv --show-kpis
   retail-dw --backend postgres --sales-file data/operational/sales_2025_02.csv --show-kpis
   ```

3. **Programar Azure Container Apps Job y publicar en Power BI Service:**

   ```bash
   az containerapp job create \
     --name retail-dw-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 4 * * *" \
     --image "<ACR_NAME>.azurecr.io/retail-dw:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/retail-dw-pg-password,identityref:system" \
     --env-vars "DB_BACKEND=postgres" "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_PORT=5432" "POSTGRES_DB=retail_dw" "POSTGRES_USER=dw_etl_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass" \
     --args "--backend" "postgres" "--show-kpis"
   ```

   Conectar **Power BI Service** contra `dw.vw_sales_bi` con TLS habilitado y programar *Scheduled Refresh* tras cada ejecución incremental.

---

### Integración en Google Cloud Platform (GCP)

1. **Autenticación ADC, Secret Manager, GCS y Artifact Registry:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   printf '%s' "<STRONG_DW_PASSWORD>" | gcloud secrets create retail-dw-pg-password --data-file=-
   gcloud storage cp data/operational/*.csv "gs://<BUCKET>/retail-dw/operational/"
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-dw:latest" .
   ```

2. **Ejecución nativa en Cloud Run Job + Cloud SQL for PostgreSQL:**

   `PostgresConfig` (`src/retail_dw/config.py`) detecta automáticamente el socket Unix `/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>` montado por Cloud SQL Auth Proxy (túnel mTLS gestionado por GCP):

   ```bash
   gcloud run jobs deploy retail-dw-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-dw:latest" \
     --region="<REGION>" \
     --service-account="sa-retail-dw@<PROJECT_ID>.iam.gserviceaccount.com" \
     --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
     --set-env-vars="DB_BACKEND=postgres,POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_PORT=5432,POSTGRES_DB=retail_dw,POSTGRES_USER=dw_etl_user" \
     --set-secrets="POSTGRES_PASSWORD=retail-dw-pg-password:latest" \
     --args="--backend,postgres,--show-kpis"

   gcloud run jobs execute retail-dw-job --region="<REGION>"
   ```

3. **Ejecución directa con contenedor endurecido (`Containerfile`) y conexión BI:**

   ```powershell
   podman build -t retail-dw:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-dw:latest --backend postgres --show-kpis
   ```

   Conectar **Looker Studio** o **Power BI Service** sobre `dw.vw_sales_bi` con TLS habilitado.

## Pruebas (funcionales + OWASP)

```powershell
pytest -v
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
