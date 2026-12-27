# 06. Lakehouse con Databricks y Delta Lake (Arquitectura Medallion)

> **Idioma / Language:** **Español** | [English](README.en.md)

Implementación de una arquitectura **Lakehouse Medallion (Bronze → Silver → Gold)** con control transaccional **ACID en Delta Lake**, **Time Travel**, optimización física (**Compaction + Z-Order** con benchmark antes/después), gobierno **Unity Catalog (RBAC + enmascaramiento de PII)**, **Databricks Asset Bundle (`databricks.yml`)**, controles **OWASP** y soporte para **Podman y Docker**.

Incluye tanto los **notebooks PySpark productivos para Azure Databricks** (`notebooks/`) como un **motor Delta Lake real ejecutable localmente** (`src/lakehouse/` con la librería oficial `deltalake` / Rust + Arrow) para correr ACID `MERGE`, Time Travel y `OPTIMIZE` sin costo cloud ni JVM local.

## Tipo de arquitectura

- **Patrón:** **Arquitectura Lakehouse Medallion (Bronze → Silver → Gold)** sobre formato de tabla abierta transaccional (**Delta Lake ACID** con `_delta_log`, `MERGE`, **Time Travel** y `OPTIMIZE Z-ORDER`) con **Gobierno Centralizado (Unity Catalog RBAC + Dynamic Masking)**.
- **Por qué esta arquitectura:** unifica la flexibilidad y bajo costo del Data Lake con las garantías ACID y el rendimiento analítico de un Data Warehouse, habilitando auditoría histórica por versión y separación clara de calidad y permisos por capa.

## Arquitectura Medallion y flujo de datos

```mermaid
flowchart LR
    A["ADLS Gen2 / Landing CSV"] --> B["Bronze (orders_raw)\nDelta Append inmutable"]
    B --> C["Silver (orders)\nCalidad + SHA-256 PII + ACID MERGE\nParticionado year/month + Z-ORDER"]
    C -->|"Filas inválidas (PII enmascarada)"| Q["Cuarentena CSV sanitizada (CWE-1236)"]
    C --> D["Gold (daily_sales_summary & category_performance)\nDelta Marts para SQL / Power BI"]
    B -.-> U["Unity Catalog\nRBAC + Masking + Tags + Linaje"]
    C -.-> U
    D -.-> U
```

## Estructura del proyecto

```text
06-databricks-lakehouse/
├── README.md / README.en.md
├── .env.example · Containerfile · databricks.yml · pyproject.toml
├── notebooks/               # 01_bronze_ingestion.py, 02_silver_cleaning.py, 03_gold_marts.py
├── sql/                     # 01_unity_catalog_governance.sql, 02_gold_analytics_queries.sql
├── src/lakehouse/           # config, logger, security, bronze, silver, gold, optimize, pipeline
└── tests/                   # Delta ACID MERGE, Time Travel, Z-Order, gobernanza UC y OWASP
```

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Medallion Delta Lake (`Bronze → Silver → Gold`)** | Data Lake Parquet plano sin log transaccional | Garantiza escrituras atómicas (`_delta_log`), `MERGE` idempotente, evolución controlada de esquema y **Time Travel** auditable (`VERSION AS OF`). |
| **Unity Catalog `USER_ISOLATION` + Volumes portátiles** | Rutas cloud acopladas (`abfss://` / `s3a://` fijas) | Un mismo bundle `databricks.yml` corre en **Azure, AWS y GCP Databricks** sin credenciales estáticas y con Dynamic PII Masking por rol. |
| **Compaction + `OPTIMIZE Z-ORDER`** | Dejar miles de archivos pequeños (*small files*) | Consolida archivos Parquet y agrupa columnas de filtro frecuentes, acelerando lecturas analíticas y reduciendo llamadas de metadatos. |
| **Motor local `deltalake` (Rust/Arrow)** | Requerir cluster Databricks pago para desarrollar | Ejecuta transacciones Delta reales localmente sin JVM ni costos cloud, con paridad contra los notebooks PySpark. |

## Gobierno con Unity Catalog (`sql/01_unity_catalog_governance.sql`)

| Rol / Principal | `bronze` | `silver` | `gold` | Enmascaramiento PII |
| :--- | :---: | :---: | :---: | :--- |
| `etl_service_principals` | `SELECT`, `MODIFY`, `CREATE` + Volume | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Acceso de proceso en Bronze para calcular SHA-256 real en Silver |
| `privacy_officer` | `SELECT` | `SELECT` | Sin acceso | Auditoría autorizada sin máscara |
| `data_engineers` | `SELECT`, `MODIFY`, `CREATE` + Volume | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Bronze enmascarado (`mask_raw_email`), Silver hash completo |
| `data_analysts` | Sin acceso | `SELECT` | `SELECT` | Silver enmascarado (`mask_email_hash`) |
| `bi_service_principal` | Sin acceso | Sin acceso | `SELECT` | Solo métricas agregadas libres de PII |

## Controles de seguridad OWASP incluidos

- **A01 (`CWE-22`):** `safe_table_path()` bloquea Path Traversal en rutas de tablas Delta; RBAC de mínimo privilegio por esquema en Unity Catalog.
- **A02 (PII & Secrets):** emails hasheados con `SHA-256` en Silver (y enmascarados también en cuarentena); `validate_governance_artifacts()` detecta fugas de tokens `dapi...` o `AccountKey=` en `databricks.yml` y SQL.
- **A03 (`CWE-20`, `CWE-1236`):** validación regex de identificadores Unity Catalog y sanitización contra CSV Formula Injection (incluyendo espacios previos).
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` y `MAX_FIELD_LENGTHS`; `Containerfile` no-root (`appuser`, UID `10001`).

## Integración y Aceleración con Rust

- **Estado actual:** en la nube, el cómputo distribuido pesado se delega de forma nativa a **Databricks Photon (motor vectorizado C++ nativo) / Apache Spark JVM** (`notebooks/`). En modo local, la capa de almacenamiento Delta ACID utiliza **`deltalake` (`delta-rs`, implementado en Rust + Apache Arrow)**, mientras que las utilidades de seguridad en `src/lakehouse/security.py` (`hash_pii_email`, `sanitize_csv_value`) corren en **Python puro** y **no importan actualmente `portfolio_fast_core`**.
- **Aceleración opcional para cuarentena y hashing PII local:** si escalas cargas locales de gran volumen en `src/lakehouse/silver.py` y deseas acelerar por lotes la sanitización `CWE-1236` (`sanitize_csv_batch`) o la pseudonimización `SHA-256` (`hash_pii_batch`), puedes compilar e instalar el crate compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)) conservando un fallback automático y sin dependencias en Python puro:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 06-databricks-lakehouse)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y pruebas con `cargo test`.

## Instalación y ejecución local (Delta Lake real)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validar gobernanza (Unity Catalog SQL + databricks.yml)
lakehouse-etl --validate-governance

# 2. Ejecutar lote 1 (crea tablas Delta Bronze, Silver v0 y Gold)
lakehouse-etl --batch-file data/landing/retail_orders_batch_1.csv --json-summary

# 3. Ejecutar lote 2 con ACID MERGE (actualiza LK-2025-0002 + inserta nuevos) + OPTIMIZE Z-ORDER
lakehouse-etl --batch-file data/landing/retail_orders_batch_2.csv --optimize --json-summary
```

## Despliegue y carga en la nube (Multi-Cloud: AWS, Microsoft Azure y GCP + Databricks Unity Catalog)

> **Cobertura nativa vs. portátil:** Este proyecto soporta **nativamente** las 3 nubes en [databricks.yml](databricks.yml) mediante **Databricks Asset Bundles (DAB)** con **Unity Catalog Shared Access Mode (`USER_ISOLATION`)**, **Volumes administrados** (`/Volumes/<catalog>/bronze/landing`) y targets dedicados (`dev-aws`/`prod-aws`, `dev-azure`/`prod-azure`, `dev-gcp`/`prod-gcp`). Los notebooks PySpark (`notebooks/01_bronze_ingestion.py`, `notebooks/02_silver_cleaning.py`, `notebooks/03_gold_aggregations.py`) y el SQL de gobernanza (`sql/01_unity_catalog_governance.sql`, `sql/02_gold_analytics_queries.sql`) son 100% portables sin URLs ni secretos hardcodeados.

### Matriz de equivalencias Multi-Cloud

| Capa / Capacidad | Amazon Web Services (AWS) | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Almacenamiento / Lakehouse** | Amazon S3 (`s3://<BUCKET>/...`) + Unity Catalog Volumes / External Locations (Delta Lake) | Azure Data Lake Storage Gen2 (`abfss://<CONTAINER>@<STORAGE_ACCOUNT>.dfs.core.windows.net/...`) + UC Volumes | Google Cloud Storage (`gs://<BUCKET>/...`) + Unity Catalog Volumes / External Locations |
| **Cómputo y Orquestación** | **AWS Databricks** (`dev-aws`/`prod-aws`, `m5d.large`, `aws_attributes`) · Alternativa nativa: AWS Glue / EMR Serverless | **Azure Databricks** (`dev-azure`/`prod-azure`, `Standard_DS3_v2`, `azure_attributes`) · Alternativa nativa: Microsoft Fabric / Synapse Spark | **GCP Databricks** (`dev-gcp`/`prod-gcp`, `n2-standard-4`, `gcp_attributes`) · Alternativa nativa: Dataproc Serverless |
| **Warehouse / Serving SQL** | Databricks SQL Warehouse · Alternativa: Amazon Athena / Redshift Spectrum (tablas Delta) | Databricks SQL Warehouse · Alternativa: Synapse Serverless SQL / Fabric Lakehouse SQL Endpoint | Databricks SQL Warehouse · Alternativa: BigLake / BigQuery External Tables sobre Delta |
| **Secretos e Identidad (IAM)** | IAM Role / Instance Profile + Databricks OAuth U2M/M2M (`databricks auth login`) + AWS Secrets Manager | Microsoft Entra ID Managed Identity / Access Connector for Azure Databricks + Azure Key Vault | GCP Service Account + Workload Identity Federation + GCP Secret Manager |
| **Monitoreo y Observabilidad** | Databricks System Tables + Amazon CloudWatch Logs / Metrics | Databricks System Tables + Azure Monitor / Log Analytics | Databricks System Tables + Google Cloud Logging / Cloud Monitoring |

**Prerrequisito común (en cualquiera de las 3 nubes):**

1. Validar gobernanza localmente antes de desplegar (`sql/01_unity_catalog_governance.sql` + `databricks.yml`):

   ```powershell
   lakehouse-etl --validate-governance
   ```

2. Ejecutar `sql/01_unity_catalog_governance.sql` en un **Databricks SQL Warehouse** para crear catálogo (`retail_lakehouse_dev` / `retail_lakehouse_prod`), esquemas (`bronze`, `silver`, `gold`), Volumes administrados, funciones `SET MASK` y RBAC. *(Si tu metastore requiere ubicación explícita por catálogo, añadir `MANAGED LOCATION` en `CREATE CATALOG` con `s3://<BUCKET>/uc`, `abfss://...` o `gs://<BUCKET>/uc`.)*
3. En producción, ejecutar `medallion_retail_job` con un Service Principal miembro del grupo `etl_service_principals` para que `notebooks/02_silver_cleaning.py` calcule hashes `SHA-256` reales sobre los emails de Bronze.

---

### Integración en AWS

**Soporte nativo del repo:** target `dev-aws` / `prod-aws` en `databricks.yml` (`m5d.large`, `aws_attributes.availability: ON_DEMAND`) + Databricks OAuth + Amazon S3 External Location (`s3://`) o UC Volume.

1. **Autenticación IAM / OIDC y Databricks CLI OAuth (cero claves `AKIA...` ni tokens PAT `dapi...`):**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws sts get-caller-identity --profile <AWS_PROFILE>
   databricks auth login --host "https://<DEPLOYMENT>.cloud.databricks.com"
   ```

2. **Aprovisionar bucket S3 privado con cifrado SSE-S3 y subir los lotes CSV de `data/landing/`:**

   ```powershell
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   # Opción portátil (recomendada): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # Alternativa External Location S3 (Unity Catalog exige s3://, nunca s3a://)
   aws s3 cp data/landing/ "s3://<BUCKET>/landing/orders/" --recursive --sse AES256 --region <AWS_REGION>
   ```

3. **Almacenar secretos opcionales (ej. webhooks o credenciales externas) en AWS Secrets Manager y vincular Databricks Secret Scope si se requiere:**

   ```powershell
   aws secretsmanager create-secret --name "retail-lakehouse/dev/config" `
     --secret-string '{"uc_catalog":"retail_lakehouse_dev"}' --region <AWS_REGION>
   ```

4. **Validar, desplegar y ejecutar el Databricks Asset Bundle en AWS (`dev-aws` / `prod-aws`):**

   ```powershell
   databricks bundle validate -t dev-aws
   databricks bundle deploy -t dev-aws
   databricks bundle run medallion_retail_job -t dev-aws
   # Con External Location S3 explícita:
   # databricks bundle run medallion_retail_job -t dev-aws --var="landing_path=s3://<BUCKET>/landing/orders"
   ```

5. **Consultar tablas Gold y Time Travel:** ejecutar `sql/02_gold_analytics_queries.sql` en Databricks SQL Warehouse (o registrar tablas Delta externas en AWS Glue Data Catalog para lectura desde Amazon Athena).

---

### Integración en Microsoft Azure

**Soporte nativo del repo:** target `dev-azure` / `prod-azure` en `databricks.yml` (`Standard_DS3_v2`, `azure_attributes.availability: ON_DEMAND_AZURE`) + Microsoft Entra ID + ADLS Gen2 (`abfss://`) + Azure Key Vault.

1. **Autenticación con Microsoft Entra ID (Managed Identity / `az login`) y Databricks CLI OAuth:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   databricks auth login --host "https://adb-<WORKSPACE_ID>.<RAND>.azuredatabricks.net"
   ```

2. **Aprovisionar ADLS Gen2 (HNS habilitado, acceso público bloqueado) y cargar `data/landing/*.csv`:**

   ```powershell
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "datalake" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   # Opción portátil (recomendada): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # Alternativa External Location ADLS Gen2 (con Access Connector / Managed Identity asignado a Storage Blob Data Contributor)
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/landing/retail_orders_batch_1.csv" --path "landing/orders/retail_orders_batch_1.csv" --auth-mode login --overwrite
   az storage fs file upload --account-name "<STORAGE_ACCOUNT>" --file-system "datalake" `
     --source "data/landing/retail_orders_batch_2.csv" --path "landing/orders/retail_orders_batch_2.csv" --auth-mode login --overwrite
   ```

3. **Gestionar secretos con Azure Key Vault (respaldando Secret Scopes de Azure Databricks sin claves estáticas):**

   ```powershell
   az keyvault create --name "<KEYVAULT_NAME>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --enable-rbac-authorization true
   ```

4. **Validar, desplegar y ejecutar el Job Medallion en Azure Databricks (`dev-azure` / `prod-azure`):**

   ```powershell
   databricks bundle validate -t dev-azure
   databricks bundle deploy -t dev-azure
   databricks bundle run medallion_retail_job -t dev-azure
   # Con External Location ADLS Gen2 explícita:
   # databricks bundle run medallion_retail_job -t dev-azure --var="landing_path=abfss://datalake@<STORAGE_ACCOUNT>.dfs.core.windows.net/landing/orders"
   ```

5. **Verificación y consumo BI:** ejecutar `sql/02_gold_analytics_queries.sql` en Databricks SQL Warehouse y conectar **Power BI** usando el principal `bi_service_principal` (solo lectura sobre el esquema `gold`, sin PII). *(Equivalente portátil sin Databricks: importar `notebooks/01_bronze_ingestion.py`–`03_gold_aggregations.py` en **Microsoft Fabric Spark / Synapse** apuntando a OneLake/ADLS Gen2.)*

---

### Integración en Google Cloud Platform (GCP)

**Soporte nativo del repo:** target `dev-gcp` / `prod-gcp` en `databricks.yml` (`n2-standard-4`, `gcp_attributes.availability: ON_DEMAND_GCP`) + ADC / Workload Identity Federation + Cloud Storage (`gs://`).

1. **Autenticación con Google Cloud ADC / Workload Identity y Databricks CLI OAuth:**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   databricks auth login --host "https://<DEPLOYMENT>.gcp.databricks.com"
   ```

2. **Aprovisionar bucket privado en Cloud Storage (UBLA + PAP) y cargar `data/landing/*.csv`:**

   ```powershell
   gcloud storage buckets create "gs://<BUCKET>" --project="<PROJECT_ID>" --location="<GCP_REGION>" `
     --uniform-bucket-level-access --public-access-prevention

   # Opción portátil (recomendada): Unity Catalog Volume
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite

   # Alternativa External Location GCS
   gcloud storage cp data/landing/*.csv "gs://<BUCKET>/landing/orders/"
   ```

3. **Almacenar configuración/secretos en GCP Secret Manager (con acceso vía Service Account de mínimo privilegio):**

   ```powershell
   gcloud services enable secretmanager.googleapis.com --project="<PROJECT_ID>"
   printf "retail_lakehouse_dev" | gcloud secrets create lakehouse-uc-catalog --data-file=- --project="<PROJECT_ID>"
   ```

4. **Validar, desplegar y ejecutar el Job Medallion en GCP Databricks (`dev-gcp` / `prod-gcp`):**

   ```powershell
   databricks bundle validate -t dev-gcp
   databricks bundle deploy -t dev-gcp
   databricks bundle run medallion_retail_job -t dev-gcp
   # Con External Location GCS explícita:
   # databricks bundle run medallion_retail_job -t dev-gcp --var="landing_path=gs://<BUCKET>/landing/orders"
   ```

5. **Verificación y consumo analítico:** ejecutar `sql/02_gold_analytics_queries.sql` en Databricks SQL Warehouse (`DESCRIBE HISTORY`, `VERSION AS OF 0`, métricas diarias y categoría). *(Equivalente portátil nativo GCP sin Databricks: ejecutar las transformaciones Delta en **Dataproc Serverless** con `--jars` de Delta Lake y exponer tablas Gold en **BigQuery / BigLake**.)*

## Ejecución en contenedor (Podman o Docker)

```powershell
# Con Podman
podman build -t databricks-lakehouse:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary

# Con Docker
docker build -t databricks-lakehouse:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" databricks-lakehouse:latest --optimize --json-summary
```

## Pruebas (Delta ACID MERGE, Time Travel, Optimize, Gobernanza y OWASP)

```powershell
pytest -v
```

## Costos estimados en Azure Databricks

- **Jobs Compute (Automated Cluster):** ~\$0.15–\$0.30/DBU + VM Spot/Standard (un job diario de 5 min cuesta < \$5/mes en desarrollo).
- **ADLS Gen2 (Standard LRS):** ~\$0.018/GB-mes; mantener `VACUUM RETAIN 168 HOURS` para equilibrar Time Travel y almacenamiento.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
