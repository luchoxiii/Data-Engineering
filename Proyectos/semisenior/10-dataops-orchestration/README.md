# 10. DataOps y Orquestación (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** **Español** | [English](README.en.md)

Automatización end-to-end de pipelines de datos aplicando principios **DataOps**: orquestación declarativa con **Apache Airflow**, transformaciones y tests con **dbt-postgres**, despliegue reproducible con **Docker/Podman Compose**, integración continua con **GitHub Actions**, gestión segura de secretos fuera del repositorio y observabilidad de SLAs, reintentos y backfills idempotentes.

---

## Tipo de arquitectura

**DataOps & Orquestación Declarativa orientada a DAGs (Apache Airflow + dbt ELT + CI/CD GitHub Actions + Quality Gates + Backfill Idempotente)**

```mermaid
flowchart LR
    CI["GitHub Actions CI/CD\n(compileall · --validate-dataops · pytest OWASP · Backfill Smoke)"] --> DAG["Apache Airflow DAGs\n(0 6 * * * · catchup=False · retries · SLA)"]
    DAG --> T1["extract_orders_batch"]
    T1 --> T2["validate_and_quarantine\n(PII SHA-256 · Rust CWE-1236)"]
    T2 -->|Inválidos| Q["Cuarentena CSV\nsanitizada CWE-1236"]
    T2 -->|Válidos| T3["load_staging_postgres\n(delete+insert por logical_date)"]
    T3 --> T4["dbt_run_models\n(stg → int → mart_daily_sales)"]
    T4 --> T5["dbt_test_quality\n(Schema + Singular Tests)"]
    T5 --> T6["publish_ops_metrics_and_alerts\n(dag_run_audit · task_run_audit · sla_alerts)"]
```

### ¿Por qué esta arquitectura? (Decisiones arquitectónicas y Trade-offs)

| Decisión arquitectónica | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Airflow declarativo (`TaskGroup` + `catchup=False` + `retries`)** | Cron jobs encadenados sin estado | Aísla fallos por tarea (`UPSTREAM_FAILED`), aplica backoff exponencial, controla `execution_timeout` y audita SLAs por corrida. |
| **Backfill parametrizado (`delete+insert` por `logical_date`)** | Reprocesar todo el histórico o sobrescribir sin fecha | Permite re-ejecutar rangos de fechas pasadas (`retail_backfill_dag`) de forma 100% idempotente sin duplicar ventas. |
| **Quality Gates (`dbt test` + CI/CD en Pull Request)** | Desplegar DAGs y modelos SQL sin validación automática | Bloquea ciclos en DAGs, credenciales filtradas, `NaN`/`Inf` y regresiones de negocio antes de llegar a producción. |
| **Motor DAG local (`dag_engine.py`) + Rust `portfolio_fast_core`** | Depender de Airflow/Docker vivo en cada prueba | Permite probar ordenamiento topológico (Kahn), timeouts, retries y SLA en segundos con aceleración Rust opcional (`SHA-256` / `CWE-1236`). |

---

## Estructura del proyecto

```text
10-dataops-orchestration/
├── README.md / README.en.md
├── .github/workflows/dataops-ci.yml
├── .env.example · compose.yaml · Containerfile · Containerfile.airflow · pyproject.toml
├── dags/                    # retail_dataops_daily_dag.py, retail_backfill_dag.py
├── dbt/                     # dbt_project.yml, profiles.yml, models/, tests/
├── docs/                    # OPERATIONAL_RUNBOOK.md
├── scripts/                 # deploy_dataops.ps1 (CWE-78)
├── sql/                     # 01_dataops_schema.sql, 02_dataops_monitoring.sql
├── src/dataops_orchestration/ # config, logger, security, dag_engine, tasks, dataops_validator, pipeline
└── tests/                   # 50 tests: DAG topológico, retries, timeouts, SLA, backfill y OWASP
```

---

## Entregables implementados

- **DAGs Apache Airflow (`dags/`):**
  - `dags/retail_dataops_daily_dag.py`: DAG diario modular con `TaskGroup`, dependencias explícitas (`>>`), `catchup=False`, `retries=3` con backoff exponencial, `execution_timeout`, `sla`, `on_failure_callback` y cero llamadas DB/HTTP en top-level.
  - `dags/retail_backfill_dag.py`: DAG parametrizado bajo demanda (`schedule=None`, `Param` con regex `YYYY-MM-DD`) para reprocesar rangos históricos de forma idempotente.
- **Motor DAG local y CLI (`src/dataops_orchestration/`):**
  - `dag_engine.py`: orden topológico (Kahn), detección de ciclos, retries exponenciales, enforcement de timeout por tarea (`TaskTimeoutError`), propagación `UPSTREAM_FAILED` y monitoreo de SLA.
  - `tasks.py`: extracción, validación estricta (`NaN`/`Inf`), deduplicación, pseudonimización PII `SHA-256`, cuarentena anti-`CWE-1236` (acelerado con `portfolio_fast_core` en Rust si está instalado, con fallback transparente a Python puro), carga idempotente por `logical_date`, materialización equivalente a `dbt` y quality gates automáticos.
  - `dataops_validator.py`: auditoría automatizada de **12 controles** sobre DAGs, dbt, Compose, GitHub Actions, SQL, `Containerfile`, scripts y secretos.
- **Proyecto dbt-postgres (`dbt/`):** `dbt_project.yml`, `profiles.yml` 100% vía `env_var()`, `stg_orders`, `int_orders_enriched`, `mart_daily_sales` (incremental `delete+insert` idempotente), tests de esquema y test singular `assert_positive_daily_revenue.sql`.
- **Docker/Podman Compose endurecido (`compose.yaml` + `Containerfile`):** PostgreSQL 16 + Airflow 2.10 enlazados solo a `127.0.0.1`, `no-new-privileges:true`, `cap_drop: [ALL]`, credenciales obligatorias vía `.env` (`${POSTGRES_PASSWORD:?}`), contenedor rootless con `USER appuser`.
- **CI/CD GitHub Actions (`.github/workflows/dataops-ci.yml`):** `permissions: contents: read`, validación estática, `--validate-dataops`, `pytest -W error` y smoke test de backfill multi-día en cada Pull Request.
- **Manual operativo (`docs/OPERATIONAL_RUNBOOK.md`) y monitoreo (`sql/02_dataops_monitoring.sql`).**

---

## Integración y Aceleración con Rust

Este proyecto integra el crate compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)) en `src/dataops_orchestration/security.py` —una biblioteca nativa en Rust puro (`cdylib` vía `ctypes`, cero dependencias externas)— para acelerar en paralelo la pseudonimización `SHA-256` de PII y la sanitización `CWE-1236` de cuarentenas ejecutadas por `src/dataops_orchestration/tasks.py`.

| Módulo consumidor | Funciones Rust (`portfolio_fast_core`) | Uso en el pipeline | Fallback automático |
| :--- | :--- | :--- | :--- |
| `src/dataops_orchestration/security.py` (invocado por `tasks.py`) | `hash_pii_email_rs`, `hash_pii_batch` | `hash_pii_email()` y `hash_pii_emails_batch()` para pseudonimización `SHA-256` multi-hilo en `validate_and_quarantine` | Python puro (`hashlib.sha256` sobre `strip().lower()`) ante `ImportError` / `OSError` |
| `src/dataops_orchestration/security.py` (invocado por `tasks.py`) | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` y `sanitize_csv_values_batch()` para cuarentenas CSV seguras (`OWASP CWE-1236`) | Python puro sin dependencias externas (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) |

### Verificación en tiempo de ejecución (`rust_acceleration_status()`)

`src/dataops_orchestration/security.py` expone `rust_acceleration_status()` (devuelve `{"portfolio_fast_core": True|False}`) y `src/dataops_orchestration/pipeline.py` incluye automáticamente el campo `rust_acceleration` en la salida de `dataops-orchestrator --json-summary`:

```python
from dataops_orchestration.security import rust_acceleration_status
print(rust_acceleration_status())  # {"portfolio_fast_core": True} si el binario Rust está activo
```

### Compilación e instalación opcional del acelerador nativo

Si el binario nativo no está instalado, el pipeline recurre automáticamente al fallback sin dependencias en Python puro con paridad verificada. Para activar la aceleración nativa en Rust:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 10-dataops-orchestration)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y ejecución de `cargo test`.

---

## Ejecución local reproducible (sin Docker/Airflow vivo)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar DAGs, dbt, Compose, GitHub Actions y controles OWASP (12 controles)
dataops-orchestrator --validate-dataops

# 2. Ejecutar DAG diario bajo demanda para una fecha lógica
dataops-orchestrator --date 2025-03-01 --json-summary

# 3. Ejecutar backfill idempotente multi-día (3 particiones)
dataops-orchestrator --start-date 2025-03-01 --end-date 2025-03-03 --json-summary

# 4. Ejecutar suite completa de pruebas funcionales y seguridad OWASP
pytest -q
```

---

## Despliegue y carga en la nube (Multi-Cloud: AWS MWAA, Microsoft Azure Managed Airflow / AKS y GCP Cloud Composer)

> **Cobertura nativa vs. portátil:** Este proyecto incluye **soporte nativo integrado** para despliegue local endurecido (`compose.yaml`, `Containerfile.airflow`), **AWS MWAA** (`.\scripts\deploy_dataops.ps1 -Target aws-mwaa`) y **GCP Cloud Composer** (`.\scripts\deploy_dataops.ps1 -Target gcp-composer`), además de `dbt/profiles.yml` y `sql/01_postgres_schema.sql` listos para **AWS RDS PostgreSQL**, **Azure Database for PostgreSQL** y **GCP Cloud SQL** con `POSTGRES_SSLMODE=require`. Para **Microsoft Azure**, los mismos DAGs (`dags/`), el paquete `src/dataops_orchestration/` y `dbt/` se despliegan en **Azure Data Factory Managed Airflow** (o Airflow en **AKS** usando `Containerfile.airflow`) con almacenamiento ADLS Gen2 y Azure Key Vault.

### Matriz de equivalencias Multi-Cloud

| Capa / Capacidad | Amazon Web Services (AWS — **Nativo `deploy_dataops.ps1`**) | Microsoft Azure (**Portátil Managed Airflow / AKS**) | Google Cloud Platform (GCP — **Nativo `deploy_dataops.ps1`**) |
| :--- | :--- | :--- | :--- |
| **Storage de DAGs, `dbt/` y Source** | Amazon S3 (`s3://<MWAA_BUCKET>/dags/`, `dags/dbt/`, `data/`) con SSE AES256 | ADLS Gen2 (`abfss://airflow@<STORAGE_ACCOUNT>.dfs.core.windows.net/`) o Git Sync directo | Google Cloud Storage (`gs://<COMPOSER_BUCKET>/dags/`, `data/dbt/`) con PAP + UBLA |
| **Orquestador Airflow** | **Amazon MWAA** (Managed Workflows for Apache Airflow) | **Azure Data Factory Managed Airflow** o **Apache Airflow en AKS** (Helm + `Containerfile.airflow`) | **Google Cloud Composer** (Airflow 2.x administrado) |
| **Base de Datos / Warehouse ELT** | **Amazon RDS for PostgreSQL** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` | **Azure Database for PostgreSQL Flexible Server** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` | **Google Cloud SQL for PostgreSQL** (`POSTGRES_SSLMODE=require`) + `dbt-postgres` |
| **Secretos e Identidad (IAM)** | IAM Execution Role + OIDC (GitHub Actions) + **AWS Secrets Manager** (`secrets.backend`) | Microsoft Entra ID Managed Identity + OIDC + **Azure Key Vault** (`AzureKeyVaultBackend`) | ADC / Workload Identity Federation + **GCP Secret Manager** (`CloudSecretManagerBackend`) |
| **Monitoreo, SLA y Alertas** | `sql/02_dataops_monitoring.sql` + Amazon CloudWatch Logs/Metrics + SNS | `sql/02_dataops_monitoring.sql` + Azure Monitor / Log Analytics + Action Groups | `sql/02_dataops_monitoring.sql` + Cloud Logging / Cloud Monitoring + Alerting |

### Stack local Docker / Podman Compose (Airflow + PostgreSQL endurecidos)

```powershell
Copy-Item .env.example .env
# Editar .env definiendo contraseñas reales para POSTGRES_PASSWORD, AIRFLOW_FERNET_KEY,
# AIRFLOW_WEBSERVER_SECRET_KEY y AIRFLOW_ADMIN_PASSWORD (nunca comitear .env)
.\scripts\deploy_dataops.ps1 -Target local-compose -ContainerCli podman
```

La UI de Airflow queda disponible únicamente en `http://127.0.0.1:8080` y PostgreSQL en `127.0.0.1:5432`.

---

### Integración en AWS

**Soporte nativo integrado en `scripts/deploy_dataops.ps1 -Target aws-mwaa`** (sube `dags/`, `src/dataops_orchestration/` y `dbt/` cifrados con `--sse AES256`) + **Amazon RDS for PostgreSQL** + **AWS Secrets Manager**.

1. **Autenticación con IAM / AWS SSO (o GitHub Actions OIDC en `.github/workflows/dataops-ci.yml`, cero claves `AKIA...`) y validación previa:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   dataops-orchestrator --validate-dataops
   ```

2. **Inicializar el esquema operacional/analítico en Amazon RDS PostgreSQL y guardar credenciales en AWS Secrets Manager:**

   ```powershell
   # Inicializar esquemas raw, staging, marts y ops (con TLS obligatorio)
   psql "host=<RDS_ENDPOINT> port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql

   # Registrar credenciales en AWS Secrets Manager (consumidas por MWAA secrets.backend)
   aws secretsmanager create-secret --name "airflow/variables/postgres_password" `
     --secret-string "<STRONG_POSTGRES_PASSWORD>" --region <AWS_REGION>
   ```

3. **Sincronizar DAGs (`dags/`), paquete Python (`src/dataops_orchestration/`) y modelos `dbt/` al bucket S3 de MWAA usando el script validado contra `CWE-78`:**

   ```powershell
   .\scripts\deploy_dataops.ps1 -Target aws-mwaa -MwaaBucket "<MWAA_BUCKET>" -AwsRegion "<AWS_REGION>"
   aws s3 sync data/source/ "s3://<MWAA_BUCKET>/data/source/" --sse AES256 --region <AWS_REGION>
   ```

4. **Ejecutar y monitorear:** configurar en MWAA `POSTGRES_HOST=<RDS_ENDPOINT>`, `POSTGRES_SSLMODE=require` y `DBT_TARGET=prod`, disparar `retail_dataops_daily` o `retail_dataops_backfill` desde Airflow UI/CLI y auditar SLAs con `sql/02_dataops_monitoring.sql` + `docs/OPERATIONAL_RUNBOOK.md`.

---

### Integración en Microsoft Azure

**Despliegue portátil** usando **Azure Data Factory Managed Airflow** (o **AKS** con `Containerfile.airflow`) + **ADLS Gen2** + **Azure Database for PostgreSQL Flexible Server** + **Azure Key Vault**.

1. **Autenticación con Microsoft Entra ID (`az login` / Managed Identity) y aprovisionamiento de almacenamiento ADLS Gen2 + Key Vault:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "airflow" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az keyvault create --name "<KEYVAULT_NAME>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --enable-rbac-authorization true
   az keyvault secret set --vault-name "<KEYVAULT_NAME>" --name "airflow-variables-postgres-password" --value "<STRONG_POSTGRES_PASSWORD>"
   ```

2. **Subir `dags/`, `src/dataops_orchestration/`, `dbt/` y `data/source/` a ADLS Gen2 (o configurar Git Sync directo en Managed Airflow):**

   ```powershell
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "dags" --destination-path "dags" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "src/dataops_orchestration" --destination-path "dags/dataops_orchestration" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "dbt" --destination-path "dags/dbt" --recursive --auth-mode login
   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "airflow" `
     --source "data/source" --destination-path "data/source" --recursive --auth-mode login
   ```

3. **Inicializar Azure Database for PostgreSQL Flexible Server y conectar `dbt/profiles.yml` (`target: prod`):**

   ```powershell
   psql "host=<PG_SERVER>.postgres.database.azure.com port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql
   ```

4. **Ejecución y secretos:** habilitar `airflow.providers.microsoft.azure.secrets.key_vault.AzureKeyVaultBackend` con la Managed Identity del entorno Airflow (ADF Managed Airflow o AKS con `Containerfile.airflow`), definir `POSTGRES_SSLMODE=require` y monitorear corridas/SLAs mediante `sql/02_dataops_monitoring.sql` y **Azure Monitor**.

---

### Integración en Google Cloud Platform (GCP)

**Soporte nativo integrado en `scripts/deploy_dataops.ps1 -Target gcp-composer`** (sincroniza `dags/`, `src/dataops_orchestration/` y `dbt/` vía OAuth/ADC hacia GCS) + **Cloud SQL for PostgreSQL** + **GCP Secret Manager**.

1. **Autenticación con ADC / Workload Identity Federation y validación local previa:**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   dataops-orchestrator --validate-dataops
   ```

2. **Almacenar secretos en GCP Secret Manager e inicializar Cloud SQL for PostgreSQL:**

   ```powershell
   gcloud services enable secretmanager.googleapis.com sqladmin.googleapis.com composer.googleapis.com --project="<PROJECT_ID>"
   printf "<STRONG_POSTGRES_PASSWORD>" | gcloud secrets create airflow-variables-postgres-password --data-file=- --project="<PROJECT_ID>"

   # Inicializar esquemas raw, staging, marts y ops (vía Cloud SQL Auth Proxy o IP privada TLS)
   psql "host=<CLOUD_SQL_HOST> port=5432 dbname=retail_dataops user=<PG_USER> sslmode=require" -f sql/01_postgres_schema.sql
   ```

3. **Desplegar DAGs, paquete Python y modelos `dbt/` al bucket de Cloud Composer usando el script endurecido (`CWE-78`):**

   ```powershell
   .\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket "<COMPOSER_BUCKET>"
   gcloud storage cp data/source/*.csv "gs://<COMPOSER_BUCKET>/data/source/"
   ```

4. **Ejecutar y monitorear DAGs en Cloud Composer:**

   ```powershell
   gcloud composer environments run "<COMPOSER_ENV>" --location "<GCP_REGION>" dags trigger -- retail_dataops_daily
   # Backfill idempotente parametrizado:
   gcloud composer environments run "<COMPOSER_ENV>" --location "<GCP_REGION>" dags trigger -- retail_dataops_backfill --conf '{"start_date":"2025-03-01","end_date":"2025-03-03"}'
   ```

   Auditar métricas operativas, duración de tareas y cumplimiento de SLAs con `sql/02_dataops_monitoring.sql`, **Cloud Monitoring** y el runbook `docs/OPERATIONAL_RUNBOOK.md`.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
