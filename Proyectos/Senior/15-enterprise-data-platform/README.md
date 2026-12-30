# Proyecto 15 — Plataforma de Datos Empresarial End-to-End (Nivel Senior / Capstone)

> **Autor:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **Licencia:** MIT License (`LICENSE`)  
> **English documentation:** [README.en.md](README.en.md)

Proyecto integrador (*Capstone Senior*) que consolida una **Plataforma de Datos Empresarial End-to-End**: ingesta heterogénea **Batch + Streaming** con watermark UTC, tolerancia a eventos tardíos y **DLQ**, arquitectura **Lakehouse Medallion (`Bronze -> Silver -> Gold`)** sobre **Parquet atómico con verificación readback**, modelado **dbt 1.11+**, orquestación **Airflow**, infraestructura **Terraform**, gobernanza **RBAC *Deny-by-Default*** + anti-PAN Luhn + auditoría **WORM**, observabilidad **SLO/SLA** (`p50`/`p95`/`p99`) y estimación **FinOps**.

---

## Tipo de arquitectura

Se implementa una arquitectura **Lakehouse Medallion Unificada (Batch + Streaming) con Gobernanza RBAC, Observabilidad SLO/FinOps e IaC**:

```mermaid
flowchart LR
    B["Batch Orders<br/>(CSV / ERP)"] --> ING["Ingesta & Contratos<br/>(UTC, Luhn anti-PAN, Dedup)"]
    S["Streaming Events<br/>(Kafka / Particiones + Watermark)"] --> ING
    ING -- "Inválidos / PAN / Sub-cent" --> DLQ["Dead Letter Queue (DLQ)"]
    ING --> BRZ["Bronze Parquet<br/>(Write + Readback + Atomic Swap)"]
    BRZ --> SLV["Silver Parquet + SQLite WAL<br/>(PII Masked + Conditional UPSERT)"]
    SLV --> GLD["Gold Marts & dbt 1.11+<br/>(Segregado por Región y Moneda)"]
    GLD --> SRV["Serving RBAC Deny-by-Default<br/>(analyst / engineer / admin)"]
    GLD --> OBS["Observabilidad SLO + FinOps<br/>+ Auditoría WORM SQLite"]
```

### ¿Por qué esta arquitectura?
- **Ingesta unificada sin pérdida de datos:** Soporta cargas batch y eventos streaming tardíos dentro de ventana de watermark, garantizando ordenamiento cronológico real en UTC y deduplicación determinística.
- **Integridad financiera y atómica:** Rechaza precios sub-centavo, omisiones silenciosas de descuento y desbordamientos `DECIMAL(14,2)`, verifica cada escritura Parquet mediante *readback* antes de reemplazar el archivo productivo y concilia `Silver` vs `Gold` con tolerancia `0.01`.
- **Seguridad y cumplimiento por diseño:** RBAC *Deny-by-Default* con rol mínimo `analyst`, bloqueo automático de tarjetas de crédito (algoritmo Luhn), sanitización CSV (CWE-1236), Terraform KMS/TLS-only y auditoría WORM inmutable.
- **Aceleración Rust opcional:** Integra `portfolio_fast_core` (PyO3) para sanitización CSV masiva y hashing SHA-256 con *fallback* transparente a Python puro.

---

## Estructura del proyecto

```text
15-enterprise-data-platform/
├── Containerfile                         # Imagen OCI rootless (USER appuser, FQDN Python 3.11)
├── compose.yaml                          # PostgreSQL 16 + Kafka 3.8 KRaft endurecidos (127.0.0.1, cap_drop ALL)
├── dags/enterprise_platform_dag.py       # DAG Airflow 2.10+ (catchup=False, max_active_runs=1, TaskGroup)
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                      # 100% env_var() sin secretos hardcodeados
│   └── models/marts/{mart_platform_kpis.sql,schema.yml}
├── docs/ENTERPRISE_PLATFORM_ARCHITECTURE.md
├── scripts/deploy_platform.ps1           # Script PowerShell endurecido (Set-StrictMode, ValidatePattern, -DryRun)
├── terraform/{main.tf,variables.tf,outputs.tf}
├── src/enterprise_platform/
│   ├── config.py                         # Configuración CWE-20 (env, roles, buckets, umbrales SLO)
│   ├── governance_obs.py                 # Calidad DQ, SLO p50/p95/p99, FinOps, Serving RBAC y WORM SQLite
│   ├── ingestion.py                      # Batch + Streaming, watermark UTC, anti-PAN Luhn, DLQ y dedup
│   ├── lakehouse.py                      # Medallion Parquet atómico + readback + SQLite WAL idempotente
│   ├── logger.py                         # Logging estructurado con LOG_LEVEL
│   ├── pipeline.py                       # CLI `enterprise-platform`
│   ├── security.py                       # OWASP CWE-22, CWE-1236, Luhn, RBAC Deny-by-Default y Rust opcional
│   └── validator.py                      # Auditoría estática de Terraform, Airflow, dbt, Compose, Containerfile y AST
└── tests/
    ├── test_enterprise_platform.py       # Pruebas end-to-end: Medallion, late events, idempotencia, SLO, FinOps, WORM
    └── test_security.py                  # Pruebas OWASP: RBAC, Luhn anti-PAN, CWE-22, CWE-1236, fail-closed cloud
```

---

## Ejecución local rápida

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 1. Validar todo el stack (Terraform, Airflow DAG, dbt, Compose, Containerfile, AST y secretos)
.\.venv\Scripts\enterprise-platform.exe --validate-platform --json-summary

# 2. Ejecutar plataforma end-to-end (Batch + Streaming + Medallion + SLO + FinOps + Serving RBAC)
.\.venv\Scripts\enterprise-platform.exe --batch-rows 120 --stream-events 80 --role analyst --finops-report --json-summary

# 3. Ejecutar suite de pruebas (warnings como error)
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Reproducibilidad en Docker y Podman (OCI Rootless)

```bash
# Imagen ejecutable con Docker
docker build -t luchoxiii/enterprise-data-platform:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/enterprise-data-platform:1.0.0 --batch-rows 100 --stream-events 60 --json-summary

# Imagen ejecutable con Podman (rootless nativo)
podman build -t luchoxiii/enterprise-data-platform:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/enterprise-data-platform:1.0.0 --validate-platform --json-summary

# Stack auxiliar local (PostgreSQL 16 + Kafka 3.8 KRaft en 127.0.0.1)
docker compose -f compose.yaml up -d   # o: podman compose -f compose.yaml up -d
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) para la pseudonimización PII y sanitización de reportes CSV:

- **Módulos y primitivas aceleradas en `src/enterprise_platform/`:**
  - `src/enterprise_platform/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos vía `hash_pii`, `sanitize_csv_value` y `sanitize_csv_values_batch`), consumidos por `src/enterprise_platform/ingestion.py` (cálculo SHA-256 de `customer_id_hash`) y `src/enterprise_platform/governance_obs.py` (sanitización OWASP `CWE-1236` de exportaciones CSV).
- **Compilación e instalación de `rust_core` (opcional):**
  ```powershell
  # Windows (PowerShell 5.1+, desde la raíz de este proyecto)
  Push-Location ..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Contenedores (desde la raíz de este proyecto)
  (cd ../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../rust_core
  ```
  *(En macOS copiar `libportfolio_fast_core.dylib`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si el binario nativo no está disponible (p. ej. contenedores rootless o entornos CI sin Rust), el pipeline utiliza automáticamente la implementación equivalente en Python puro (`hashlib` + sanitización `CWE-1236`) sin dependencias externas de compilación. El estado se reporta automáticamente en `--json-summary` (`rust_acceleration`) y mediante:
  ```powershell
  python -c "from enterprise_platform.security import rust_acceleration_status; print(rust_acceleration_status())"
  enterprise-platform --batch-rows 120 --stream-events 80 --role analyst --json-summary
  ```

---

## Despliegue y carga en la nube

> **Cobertura nativa vs. portátil en este repositorio:** Este proyecto Capstone incluye **infraestructura Terraform nativa para AWS** (`terraform/main.tf`, `terraform/variables.tf`, `terraform/outputs.tf` — S3 Medallion cifrado con KMS, bloqueo público total, TLS-only y política IAM mínimo privilegio sobre `bronze/*`, `silver/*`, `gold/*`), script de despliegue endurecido (`scripts/deploy_platform.ps1`), **orquestación Airflow 2.10+ portátil** (`dags/enterprise_platform_dag.py`), **modelos dbt 1.11+ portátiles** (`dbt/profiles.yml` con `sslmode: verify-full` en `prod` y `dbt/models/marts/mart_platform_kpis.sql`) y contenedor OCI rootless (`Containerfile`). El DAG Airflow, los modelos dbt y el contenedor rootless operan en **AWS (MWAA/EKS + RDS/Redshift)**, **Microsoft Azure (AKS/Managed Airflow + ADLS Gen2 + PostgreSQL Flexible/Synapse)** y **GCP (Cloud Composer/GKE + GCS + Cloud SQL/BigQuery)**.

### Matriz de equivalencias Multi-Cloud

| Capacidad | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Soporte en el repo |
| :--- | :--- | :--- | :--- | :--- |
| **Lakehouse Storage (Bronze/Silver/Gold)** | Amazon S3 (`terraform/main.tf`, SSE-KMS + versioning + TLS-only) | Azure ADLS Gen2 (HNS + CMK vía Key Vault + acceso privado) | Google Cloud Storage (`uniform_bucket_level_access` + CMEK + `public_access_prevention`) | **Nativo** en AWS (`terraform/`) · **Portátil** en Azure/GCP |
| **Streaming & Orquestación (Airflow/K8s)** | Amazon MSK + Amazon MWAA / Airflow en EKS | Azure Event Hubs (Kafka endpoint) + Managed Airflow (Fabric/AKS) | Managed Service for Apache Kafka (o Pub/Sub) + Cloud Composer / GKE | **Nativo multi-cloud** (`dags/enterprise_platform_dag.py`, `compose.yaml`) |
| **Warehouse & Modelado dbt** | Amazon RDS/Aurora PostgreSQL (`sslmode=verify-full`) o Amazon Redshift | Azure Database for PostgreSQL Flexible Server / Synapse / Azure Databricks | Cloud SQL for PostgreSQL (`sslmode=verify-full`) / BigQuery | **Nativo multi-cloud** (`dbt/profiles.yml`, `dbt/models/marts/`) |
| **Gobierno, RBAC, IAM/OIDC & Secretos** | IAM OIDC (`var.platform_role_arn`) + KMS CMK + Secrets Manager + Lake Formation | Entra ID Managed Identity + Key Vault + Microsoft Purview / Unity Catalog | Workload Identity Federation / ADC + Cloud KMS + Secret Manager + Dataplex | **Nativo** en AWS (`terraform/main.tf`) · **Portátil** en Azure/GCP |
| **IaC, Observabilidad SLO & FinOps** | Terraform + CloudWatch Metrics/Alarms + Cost Explorer + WORM Audit | Terraform + Azure Monitor + Cost Management + WORM Audit | Terraform + Cloud Monitoring + Cloud Billing Export + WORM Audit | **Nativo** (`scripts/deploy_platform.ps1`, `governance_obs.py`) |

### Integración en AWS

**Nativo en el repo:** `terraform/main.tf` (S3 + KMS con rotación anual + bloqueo público + `DenyInsecureTransport` + `aws_iam_policy.lakehouse_least_privilege`), `scripts/deploy_platform.ps1`, `dags/enterprise_platform_dag.py` y `dbt/profiles.yml`.

1. **Autenticación federada OIDC / AWS SSO y provisión del Lakehouse con Terraform:**
   ```powershell
   aws sso login --profile platform-prod
   $env:AWS_PROFILE = "platform-prod"
   $env:CLOUD_REGION = "us-east-1"
   aws sts get-caller-identity   # Verificar cuenta <AWS_ACCOUNT_ID>

   # Auditoría previa y plan en staging (DryRun + ejecución real)
   enterprise-platform --validate-platform --json-summary
   .\scripts\deploy_platform.ps1 -Environment staging -Action plan -DryRun
   .\scripts\deploy_platform.ps1 -Environment prod -Action apply -ApprovalTicket CHG-202615
   ```
   Pasar `-var="platform_role_arn=arn:aws:iam::<AWS_ACCOUNT_ID>:role/enterprise-platform-runner"` (definido en `terraform/variables.tf`) para restringir la política `DenyInsecureTransport` y el acceso Medallion al rol de ejecución real.
2. **Publicar el DAG en Amazon MWAA y construir los marts dbt contra RDS/Aurora PostgreSQL:**
   ```powershell
   # Subir DAG al bucket S3 de MWAA
   aws s3 cp dags/enterprise_platform_dag.py "s3://<mwaa-dags-bucket>/dags/enterprise_platform_dag.py" --sse aws:kms

   # Inyectar credenciales desde AWS Secrets Manager y ejecutar dbt build (TLS verify-full)
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<rds-platform-prod>.<region>.rds.amazonaws.com"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = aws secretsmanager get-secret-value --secret-id "platform15/prod/postgres" --query SecretString --output text
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Integración en Microsoft Azure

**Nativo (Airflow DAG + dbt + OCI Container) + Portátil (ADLS Gen2 + Event Hubs + AKS/Managed Airflow + PostgreSQL Flexible Server):**

1. **Autenticación Entra ID y aprovisionamiento de ADLS Gen2 (HNS) + Event Hubs (Kafka) + Key Vault:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-enterprise-platform-15 --location eastus2
   az storage account create --name stplatform15prod --resource-group rg-enterprise-platform-15 `
     --location eastus2 --sku Standard_GRS --kind StorageV2 --hns true `
     --min-tls-version TLS1_2 --allow-blob-public-access false --allow-shared-key-access false
   az storage fs create --name lakehouse --account-name stplatform15prod --auth-mode login
   az keyvault create --name "<kv-platform15-prod>" --resource-group rg-enterprise-platform-15 --location eastus2 --enable-rbac-authorization true
   ```
2. **Publicar imagen rootless en ACR, desplegar DAG Airflow y ejecutar dbt sobre PostgreSQL Flexible Server:**
   ```powershell
   az acr build --registry "<acr_platform15>" --image enterprise-data-platform:1.0.0 --file Containerfile .

   # Cargar DAG dags/enterprise_platform_dag.py en Azure Managed Airflow / AKS y correr dbt build
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<pg-platform15-prod>.postgres.database.azure.com"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = az keyvault secret show --vault-name "<kv-platform15-prod>" --name "postgres-password" --query value -o tsv
   dbt build --project-dir dbt --profiles-dir dbt
   ```
   Los archivos Parquet Medallion en `abfss://lakehouse@stplatform15prod.dfs.core.windows.net/{bronze,silver,gold}/` se gobiernan con **Microsoft Purview** o **Azure Databricks Unity Catalog**.

### Integración en Google Cloud Platform (GCP)

**Nativo (Airflow DAG + dbt + OCI Container) + Portátil (GCS + Cloud Composer + Cloud SQL/BigQuery + Secret Manager):**

1. **Autenticación federada (ADC / Workload Identity Federation) y creación del Lakehouse GCS endurecido:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   gcloud storage buckets create "gs://enterprise-platform-lakehouse-15-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention
   gcloud storage buckets update "gs://enterprise-platform-lakehouse-15-<GCP_PROJECT_ID>" --versioning
   ```
2. **Desplegar el DAG en Cloud Composer (Airflow 2.x) y ejecutar dbt contra Cloud SQL for PostgreSQL:**
   ```powershell
   gcloud composer environments storage dags import `
     --environment "composer-platform-15-prod" `
     --location us-central1 `
     --source dags/enterprise_platform_dag.py

   # Obtener contraseña desde Secret Manager y ejecutar dbt build (sslmode=verify-full)
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<cloudsql-private-ip>"
   $env:POSTGRES_PORT = "5432"
   $env:POSTGRES_USER = "platform_user"
   $env:POSTGRES_DB = "enterprise_platform"
   $env:POSTGRES_PASSWORD = gcloud secrets versions access latest --secret="platform15-postgres-password" --project="<GCP_PROJECT_ID>"
   dbt build --project-dir dbt --profiles-dir dbt
   ```
   Alternativamente, conectar el bucket GCS a **BigQuery BigLake** y **Dataplex** para analítica serverless y gobierno centralizado.

### Política *fail-closed* y arquitectura de referencia

- **Política *fail-closed*:** Con `EXECUTION_MODE=cloud`, el CLI `enterprise-platform` bloquea cualquier simulación local silenciosa para garantizar que la carga productiva ocurra únicamente en los motores cloud gestionados.
- **Arquitectura detallada:** Ver [docs/ENTERPRISE_PLATFORM_ARCHITECTURE.md](docs/ENTERPRISE_PLATFORM_ARCHITECTURE.md) para decisiones de diseño, SLOs, FinOps y reconciliación contable Silver vs. Gold.
