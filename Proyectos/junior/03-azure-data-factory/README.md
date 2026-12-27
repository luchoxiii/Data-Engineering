# 03. Integración con Azure Data Factory

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline de integración parametrizado con **Azure Data Factory (ADF)**, **Azure Data Lake Storage Gen2 (ADLS Gen2)** y **Azure SQL Database**, diseñado con controles de seguridad **OWASP (Top 10 / ASVS / Container Security)** y soporte completo para desarrollo local con **Podman** o **Docker**.

## Tipo de arquitectura

- **Patrón:** **Integración Orquestada Cloud-Native (ELT Parametrizado: Landing → ADLS Gen2 Raw → SQL Staging → MERGE Curated)**.
- **Por qué esta arquitectura:** separa el movimiento de datos declarativo/parametrizado (Azure Data Factory) del almacenamiento jerárquico (ADLS Gen2) y la consolidación transaccional (`usp_merge_sales_from_staging` en Azure SQL), permitiendo reprocesar por `processingDate` sin código imperativo acoplado ni credenciales hardcodeadas.

## Arquitectura y flujo de datos

```mermaid
flowchart LR
    A["CSV de origen (landing/sales)"] --> B["ADF: ValidateSourceFile"]
    B --> C["ADF: CopySourceToAdlsRaw"]
    C --> D["ADLS Gen2: raw/sales/processing_date=YYYY-MM-DD/"]
    D --> E["Transformación & Validación"]
    E -->|"Registros inválidos"| F["Cuarentena sanitizada (CWE-1236)"]
    E -->|"Registros válidos"| G["ADF: CopyAdlsToSqlStaging (adf.stg_sales)"]
    G --> H["ADF: MergeStagingToCurated (usp_merge_sales_from_staging)"]
    H --> I[("Azure SQL: adf.sales_curated + adf.pipeline_runs")]
```

## Estructura del proyecto

```text
03-azure-data-factory/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── adf/                     # linked_services/, datasets/, pipelines/, triggers/ (JSON declarativos)
├── scripts/                 # setup_azure.ps1, deploy_adf_artifacts.ps1, cleanup_azure.ps1
├── sql/                     # 01_schema_azure_sql.sql, 02_analytics_queries.sql
├── src/adf_pipeline/        # config, adls_storage, transform, sql_loader, adf_validator, pipeline, logger
└── tests/                   # Validación ADF, emulación local, MERGE idempotente y suite OWASP
```

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **ELT declarativo parametrizado (`processingDate`)** | Scripts de copia con rutas fijas | Permite backfills por fecha y promoción limpia entre `dev`/`prod` sin modificar código ni JSONs. |
| **System-Assigned Managed Identity + Key Vault** | Account keys, SAS tokens o passwords SQL | Elimina credenciales estáticas (OWASP A02 / CWE-798) y aplica RBAC acotado al contenedor `datalake`. |
| **Staging SQL (`adf.stg_sales`) + `MERGE` transaccional** | Carga directa a la tabla curada | Garantiza consolidación atómica e idempotente (`usp_merge_sales_from_staging`) sin duplicados ante re-ejecuciones. |
| **Validador estático `adf_validator.py` + Cuarentena `CWE-1236`** | Desplegar JSONs sin auditoría previa | Bloquea secretos o TLS débil antes de subir a Azure y sanitiza cuarentena `CWE-1236` en Python puro (con opción de instalar `portfolio_fast_core` en Rust). |

## Artefactos de Azure Data Factory (`adf/`)

- **Linked Services (`adf/linked_services/`):**
  - `ls_key_vault.json` — Azure Key Vault con System-Assigned Managed Identity.
  - `ls_adls_gen2.json` — ADLS Gen2 (`AzureBlobFS`) autenticado por Managed Identity (sin account keys ni SAS tokens).
  - `ls_azure_sql.json` — Azure SQL con Managed Identity, `encrypt: "mandatory"` y `trustServerCertificate: false`.
- **Datasets parametrizados (`adf/datasets/`):**
  - `ds_source_sales_csv.json`, `ds_adls_sales_raw.json`, `ds_azure_sql_stg_sales.json`.
- **Pipeline (`adf/pipelines/pl_ingest_sales_to_sql.json`):**
  - Parámetros: `targetContainer`, `sourceFolderPath`, `sourceFileName`, `processingDate`.
  - Actividades: `ValidateSourceFile` → `CopySourceToAdlsRaw` → `CopyAdlsToSqlStaging` → `MergeStagingToCurated`.
- **Trigger (`adf/triggers/tr_daily_sales_ingestion.json`):**
  - `ScheduleTrigger` diario (02:00 UTC) pasando `processingDate` dinámicamente.

## Controles de seguridad OWASP implementados

- **A01 — Broken Access Control (`CWE-22`):** validación estricta anti-Path Traversal en rutas ADLS (`validate_adls_path` + `is_relative_to`); RBAC acotado al contenedor `datalake` y Key Vault; `--allow-blob-public-access false`.
- **A02 — Cryptographic Failures & Secrets (`CWE-798`, `CWE-319`):** cero credenciales hardcodeadas; validador automático (`adf_validator.py`) que rechaza passwords/keys en JSONs de ADF y exige TLS 1.2 + `encrypt="mandatory"`.
- **A03 — Injection (`CWE-89`, `CWE-1236`, `CWE-20`):** SQL 100% parametrizado, sanitización anti-CSV Formula Injection en cuarentena y validación regex de identificadores Azure.
- **A04/A05 — DoS & Container Hardening (`CWE-400`, `CWE-250`):** límite `MAX_INPUT_FILE_MB`, validación de longitudes `NVARCHAR`, `Containerfile` con usuario no-root (`appuser`, UID `10001`), y `docker-compose.yml` en `127.0.0.1` con `no-new-privileges:true`.

## Integración y Aceleración con Rust

- **Estado actual:** este proyecto ejecuta en **Python puro** de forma local (`src/adf_integration/transform.py` implementa `sanitize_csv_value()` directamente en Python sin importar actualmente `portfolio_fast_core`) y delega la ejecución en la nube de manera nativa a **Azure Data Factory** y **Azure SQL Database** (`usp_merge_sales_from_staging`).
- **Aceleración opcional para preprocesamiento local a escala:** si necesitas acelerar la sanitización masiva de cuarentenas CSV (`CWE-1236`) o incorporar pseudonimización de PII en preprocesamiento local antes de ingestar a ADLS Gen2 / ADF, puedes compilar e instalar el crate compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)) y consumir `sanitize_csv_batch` / `hash_pii_batch` manteniendo un fallback automático y sin dependencias a Python puro:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 03-azure-data-factory)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para ver el catálogo completo de funciones y comandos en Linux/macOS.

## Instalación local

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

## Ejecución y validación

### 1. Validar artefactos ADF y reglas OWASP

```powershell
adf-pipeline --validate-adf
```

### 2. Ejecutar el pipeline parametrizado localmente (sin costo en Azure)

```powershell
adf-pipeline --processing-date 2025-02-28
```

### 3. Ejecutar con Podman o Docker (`Containerfile` + Azurite)

```powershell
# Levantar emulador Azurite en 127.0.0.1:10000-10002
podman compose up -d          # o: docker compose up -d

# Construir y correr el pipeline en contenedor no-root (Podman)
podman build -t adf-pipeline:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" adf-pipeline:latest --processing-date 2025-02-28

# Alternativa con Docker
docker build -t adf-pipeline:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" adf-pipeline:latest --processing-date 2025-02-28
```

## Despliegue y carga en la nube (Guía Multi-Cloud: Azure Nativo, AWS y GCP)

> **Soporte en el repositorio:**
> - **Integración nativa en Microsoft Azure:** incluye artefactos declarativos de Azure Data Factory (`adf/linked_services/`, `adf/datasets/`, `adf/pipelines/pl_ingest_sales_to_sql.json`, `adf/triggers/tr_daily_sales_ingestion.json`), scripts IaC (`scripts/setup_azure.ps1`, `scripts/deploy_adf_artifacts.ps1`, `scripts/cleanup_azure.ps1`), esquema T-SQL con `MERGE` (`sql/01_schema_azure_sql.sql`, `sql/02_analytics_queries.sql`) y validador OWASP (`adf-pipeline --validate-adf`).
> - **Integración portable en AWS y GCP:** el patrón parametrizado *Landing → Raw por `processing_date=YYYY-MM-DD` → Validación/Cuarentena (`Containerfile` + `adf-pipeline --processing-date`) → SQL Staging + `MERGE`* se replica de forma equivalente con **S3 + AWS Step Functions/ECS Fargate + Amazon RDS for SQL Server** o **Cloud Storage + Cloud Workflows/Cloud Run Jobs + Cloud SQL for SQL Server**, reutilizando `data/source/sales_daily.csv`, `Containerfile` y `sql/01_schema_azure_sql.sql`.

### Matriz de equivalencias Multi-Cloud

| Capa de integración | Microsoft Azure (Nativo) | AWS (Portable) | Google Cloud Platform (Portable) |
| :--- | :--- | :--- | :--- |
| **Landing & Raw Data Lake** | ADLS Gen2 (`datalake/landing/sales` → `raw/sales/processing_date=...`) | Amazon S3 (`s3://<BUCKET>/landing/sales/` → `raw/sales/processing_date=...`) | Cloud Storage (`gs://<BUCKET>/landing/sales/` → `raw/sales/processing_date=...`) |
| **Orquestación parametrizada** | Azure Data Factory (`pl_ingest_sales_to_sql` + `tr_daily_sales_ingestion`) | AWS Step Functions + EventBridge + ECS Fargate (`Containerfile`) | Cloud Workflows + Cloud Scheduler + Cloud Run Jobs (`Containerfile`) |
| **Base SQL (Staging + `MERGE`)** | Azure SQL Database (`sql/01_schema_azure_sql.sql`) | Amazon RDS for SQL Server (`sql/01_schema_azure_sql.sql`) | Cloud SQL for SQL Server (`sql/01_schema_azure_sql.sql`) |
| **Secretos e Identidad (IAM)** | Entra ID System-Assigned Managed Identity + Azure Key Vault | IAM Role / OIDC + AWS Secrets Manager | ADC / Workload Identity Federation + Secret Manager |
| **Observabilidad y Auditoría** | ADF Monitor + Log Analytics + `adf.pipeline_runs` | CloudWatch Logs + Step Functions History + `adf.pipeline_runs` | Cloud Logging + Workflows Executions + `adf.pipeline_runs` |

---

### Integración en Microsoft Azure *(Nativo en el repositorio)*

1. **Autenticarse y aprovisionar la infraestructura base endurecida (ADLS Gen2 con TLS 1.2, Key Vault RBAC, ADF con Managed Identity y Azure SQL Entra-only):**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   .\scripts\setup_azure.ps1 `
     -ResourceGroup "<RESOURCE_GROUP>" `
     -StorageAccount "<STORAGE_ACCOUNT>" `
     -DataFactoryName "<ADF_NAME>" `
     -KeyVaultName "<KEY_VAULT>" `
     -SqlServerName "<SQL_SERVER_NAME>" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

2. **Subir el CSV de entrada (`data/source/sales_daily.csv`) a ADLS Gen2 (`landing/sales`) usando Entra ID (espere ~60 s tras asignar RBAC):**

   ```powershell
   az storage fs directory create `
     --name "landing/sales" `
     --file-system datalake `
     --account-name "<STORAGE_ACCOUNT>" `
     --auth-mode login

   az storage fs file upload `
     --source "data/source/sales_daily.csv" `
     --path "landing/sales/sales_daily.csv" `
     --file-system datalake `
     --account-name "<STORAGE_ACCOUNT>" `
     --auth-mode login `
     --overwrite
   ```

3. **Inicializar el esquema en Azure SQL Database y otorgar permisos a la Managed Identity de ADF:**

   ```powershell
   sqlcmd -S "<SQL_SERVER_NAME>.database.windows.net" -d "sqldb-retail-dw" `
     --authentication-method=ActiveDirectoryDefault `
     -i sql/01_schema_azure_sql.sql
   ```

   Luego habilitar la identidad administrada de ADF dentro de `sqldb-retail-dw`:

   ```sql
   CREATE USER [<ADF_NAME>] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [<ADF_NAME>];
   ALTER ROLE db_datawriter ADD MEMBER [<ADF_NAME>];
   GRANT EXECUTE ON SCHEMA::adf TO [<ADF_NAME>];
   ```

4. **Validar y desplegar automáticamente los artefactos declarativos (`adf/`) en Azure Data Factory:**

   ```powershell
   adf-pipeline --validate-adf

   .\scripts\deploy_adf_artifacts.ps1 `
     -ResourceGroup "<RESOURCE_GROUP>" `
     -DataFactoryName "<ADF_NAME>" `
     -StorageAccount "<STORAGE_ACCOUNT>" `
     -KeyVaultName "<KEY_VAULT>" `
     -SqlServerFqdn "<SQL_SERVER_NAME>.database.windows.net" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

5. **Disparar una corrida parametrizada de carga (formato JSON requerido por Azure CLI) y monitorear:**

   ```powershell
   $params = '{"targetContainer":"datalake","sourceFolderPath":"landing/sales","sourceFileName":"sales_daily.csv","processingDate":"2025-02-28"}'
   az datafactory pipeline create-run `
     --resource-group "<RESOURCE_GROUP>" `
     --factory-name "<ADF_NAME>" `
     --name "pl_ingest_sales_to_sql" `
     --parameters $params
   ```

   Verificar los resultados en `adf.sales_curated`, `adf.sales_quarantine` y `adf.pipeline_runs` ejecutando `sql/02_analytics_queries.sql` en Azure SQL.

6. **Limpieza total al terminar las pruebas:**

   ```powershell
   .\scripts\cleanup_azure.ps1 -ResourceGroup "<RESOURCE_GROUP>"
   ```

---

### Integración en AWS *(Patrón portable: S3 + ECS Fargate / Step Functions + RDS for SQL Server)*

Permite replicar el flujo *Landing → Raw particionado por fecha → Validación + Cuarentena → Staging/MERGE T-SQL* en AWS:

1. **Autenticación IAM / OIDC, secretos y bucket S3 endurecido:**

   ```bash
   aws sts get-caller-identity

   aws s3api create-bucket --bucket "<BUCKET>" --region "<REGION>"
   aws s3api put-public-access-block --bucket "<BUCKET>" \
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

   # Subir el archivo diario a la zona landing
   aws s3 cp data/source/sales_daily.csv "s3://<BUCKET>/landing/sales/sales_daily.csv" --sse AES256

   # Guardar credencial SQL de RDS en AWS Secrets Manager
   aws secretsmanager create-secret --name "adf-portable/sql-password" --secret-string "<STRONG_SQL_PASSWORD>" --region "<REGION>"
   ```

2. **Publicar el contenedor (`Containerfile`) en ECR y ejecutar la validación/transformación por fecha (`processing_date`):**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/adf-pipeline:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/adf-pipeline:latest"

   # Emular localmente/en ECS el paso raw + quarantine y archivar en S3
   adf-pipeline --processing-date 2025-02-28
   aws s3 sync data/adls_gen2/datalake/raw/ "s3://<BUCKET>/raw/" --sse AES256
   aws s3 sync data/quarantine/ "s3://<BUCKET>/quarantine/" --sse AES256
   ```

3. **Inicializar el esquema T-SQL (`sql/01_schema_azure_sql.sql`) y consultar en Amazon RDS for SQL Server:**

   ```bash
   SQL_PASS="$(aws secretsmanager get-secret-value --secret-id adf-portable/sql-password --query SecretString --output text --region <REGION>)"
   sqlcmd -S "<RDS_SQLSERVER_ENDPOINT>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/01_schema_azure_sql.sql
   sqlcmd -S "<RDS_SQLSERVER_ENDPOINT>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/02_analytics_queries.sql
   ```

   Para automatizar la secuencia diaria (equivalente a `pl_ingest_sales_to_sql` + `tr_daily_sales_ingestion`), encadenar la tarea ECS Fargate y el procedimiento `EXEC adf.usp_merge_sales_from_staging @processing_date = '2025-02-28'` desde **AWS Step Functions** con disparo diario en **EventBridge Scheduler**.

---

### Integración en Google Cloud Platform (GCP) *(Patrón portable: GCS + Cloud Run Jobs / Workflows + Cloud SQL for SQL Server)*

1. **Autenticación ADC, bucket GCS privado y Secret Manager:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   gcloud storage buckets create "gs://<BUCKET>" --location="<REGION>" --uniform-bucket-level-access --public-access-prevention
   gcloud storage cp data/source/sales_daily.csv "gs://<BUCKET>/landing/sales/sales_daily.csv"

   printf '%s' "<STRONG_SQL_PASSWORD>" | gcloud secrets create adf-portable-sql-password --data-file=-
   ```

2. **Desplegar el contenedor `Containerfile` como Cloud Run Job y sincronizar la zona `raw/`:**

   ```bash
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/adf-pipeline:latest" .

   gcloud run jobs deploy adf-sales-ingestion-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/adf-pipeline:latest" \
     --region="<REGION>" \
     --service-account="sa-adf-portable@<PROJECT_ID>.iam.gserviceaccount.com" \
     --args="--processing-date,2025-02-28"

   gcloud run jobs execute adf-sales-ingestion-job --region="<REGION>"
   gcloud storage cp -r data/adls_gen2/datalake/raw/* "gs://<BUCKET>/raw/"
   ```

3. **Inicializar el esquema T-SQL (`sql/01_schema_azure_sql.sql`) en Cloud SQL for SQL Server y auditar:**

   ```bash
   SQL_PASS="$(gcloud secrets versions access latest --secret=adf-portable-sql-password)"
   sqlcmd -S "<CLOUDSQL_IP>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/01_schema_azure_sql.sql
   sqlcmd -S "<CLOUDSQL_IP>,1433" -d "sqldb_retail_dw" -U "<SQL_USER>" -P "$SQL_PASS" -N -i sql/02_analytics_queries.sql
   ```

   Orquestar el paso parametrizado diario (`02:00 UTC`, equivalente a `tr_daily_sales_ingestion.json`) con **Cloud Scheduler → Cloud Workflows**.

## Pruebas (funcionales + suite OWASP)

```powershell
pytest -v
```

## Costos estimados y monitoreo

- **Azure Data Factory:** ~\$1 por cada 1.000 ejecuciones de actividad; con pruebas diarias de portafolio el costo mensual es < \$1 USD.
- **ADLS Gen2 (Standard LRS):** ~\$0.018 por GB/mes.
- **Azure SQL Database (Basic / Serverless):** desde ~\$5/mes (o nivel gratuito de Azure SQL Database con 100.000 vCore-segundos/mes).
- **Monitoreo:** consultar `adf.pipeline_runs` (`sql/02_analytics_queries.sql`) y la pestaña *Monitor* de ADF Studio.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
