# 11. Lakehouse Empresarial Multi-Cloud (AWS + Azure + GCP · Delta Lake + Iceberg v2 · Terraform)

> **Idioma / Language:** **Español** | [English](README.en.md)

Arquitectura de referencia **Nivel Senior** para un **Lakehouse empresarial portable y agnóstico de nube** que integra **AWS S3**, **Azure ADLS Gen2** y **GCP GCS** bajo formatos abiertos interoperables (**Delta Lake + Apache Iceberg v2 / patrón UniForm**), catálogo federado con **RBAC/ABAC**, estimación **FinOps** (incluyendo impacto de egress cross-cloud) y módulos **Terraform** endurecidos.

---

## Tipo de arquitectura

**Lakehouse Empresarial Multi-Cloud Desacoplado (AWS S3 + Azure ADLS Gen2 + GCP GCS → Open Table Formats Delta Lake & Apache Iceberg v2 sobre Parquet compartido + Catálogo Federado RBAC + IaC Terraform)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Fuentes Multi-Cloud (Raw Object Storage)"]
        S3["AWS S3<br/>(CSV · SSE-KMS · IAM OIDC)"]
        ADLS["Azure ADLS Gen2<br/>(JSONL · HNS · Entra ID)"]
        GCS["GCP GCS<br/>(CSV · CMEK · WIF/ADC)"]
    end

    subgraph TB2["Trust Boundary 2: Ingesta & Validación"]
        ING["Ingesta & Validación<br/>(Decimal exacto · PII SHA-256 · CWE-1236)"]
        QUAR["Cuarentena Enmascarada<br/>(Registros Inválidos · Sin PII Cruda)"]
    end

    subgraph TB3["Trust Boundary 3: Lakehouse Unificado & Gobierno"]
        PARQ["Medallion Parquet Unificado<br/>(Bronze → Silver Dedup → Gold USD)"]
        OPEN["Delta Lake & Apache Iceberg v2<br/>(PyIceberg · UniForm · Time Travel)"]
        CAT["Catálogo Federado RBAC & OS Lock<br/>(Deny-by-Default · Linaje · Auditoría)"]
    end

    subgraph TB4["Trust Boundary 4: Cloud Sync, FinOps & Terraform IaC"]
        SYNC["Cloud Sync Multi-Proveedor<br/>(Databricks · BigQuery · Trino)"]
        FINOPS["Estimador FinOps TCO<br/>(Egress Cross-Cloud · Tiering)"]
        IAC["Terraform IaC Multi-Cloud<br/>(AWS + Azure + GCP + Governance)"]
    end

    S3 --> ING
    ADLS --> ING
    GCS --> ING
    ING -- "Inválidos" --> QUAR
    ING --> PARQ
    PARQ --> OPEN
    OPEN --> CAT
    CAT --> SYNC
    CAT --> FINOPS
    IAC -. "Aprovisiona Storage & IAM" .-> PARQ
    IAC -. "Políticas RBAC" .-> CAT
```

---

## Entregables implementados

- **Arquitectura, Matriz de Decisiones y DR/BCP:** [docs/ARCHITECTURE_AND_DECISIONS.md](docs/ARCHITECTURE_AND_DECISIONS.md) (requisitos funcionales/no funcionales, Delta vs Iceberg vs UniForm/XTable, Zero-Trust OIDC/Managed Identity/Workload Identity, PrivateLink/PSC y RPO/RTO).
- **Estimación FinOps Multi-Cloud:** [docs/COST_ESTIMATION.md](docs/COST_ESTIMATION.md) + calculador ejecutable `src/multicloud_lakehouse/finops.py` (`--finops-report`).
- **Módulos Terraform Multi-Cloud (`terraform/`):**
  - `modules/aws_lakehouse`: S3 SSE-KMS con rotación, 4 bloqueos públicos, versioning, lifecycle Glacier 90d, IAM least-privilege.
  - `modules/azure_lakehouse`: ADLS Gen2 (`is_hns_enabled=true`), `TLS1_2`, acceso público deshabilitado, User-Assigned Managed Identity.
  - `modules/gcp_lakehouse`: GCS `uniform_bucket_level_access=true`, `public_access_prevention="enforced"`, lifecycle Nearline 90d, Service Account least-privilege.
  - `modules/governance_catalog`: external locations federadas, formatos Delta/Iceberg y políticas RBAC.
- **Pipeline demostrativo y motor UniForm (`src/multicloud_lakehouse/`):**
  - `storage.py`: abstracción 3-cloud (`aws_s3`, `azure_adls`, `gcp_gcs`) + adaptadores cloud fail-fast.
  - `table_formats.py`: escritura PyArrow Parquet sin duplicación física + commits **Delta Lake** e **Iceberg v2** + **Time Travel** + idempotencia por hash lógico.
  - `catalog.py`: catálogo federado central con **RBAC Deny-by-Default**, bitácora de auditoría y linaje multi-cloud.
  - `security.py`: OWASP `CWE-1236` (acelerado con Rust `portfolio_fast_core` + fallback Python), `CWE-22`, `CWE-400`, `A02` PII `SHA-256` y enmascaramiento en Bronze/cuarentena.
  - `validator.py`: auditoría automatizada de 11 controles IaC/arquitectura/OWASP (`--validate-multicloud`).

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar módulos Terraform (AWS/Azure/GCP/Catálogo), docs, FinOps y OWASP
multicloud-lakehouse --validate-multicloud

# 2. Ejecutar flujo demostrativo multi-cloud (AWS S3 + Azure ADLS + GCP GCS -> Delta + Iceberg v2)
multicloud-lakehouse --format both --json-summary

# 3. Consultar estimación FinOps y matriz Delta vs Iceberg
multicloud-lakehouse --finops-report
multicloud-lakehouse --format-matrix

# 4. Ejecutar pruebas funcionales y de seguridad OWASP
pytest -q
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) y soporte opcional para **`orjson`** (serialización JSON SIMD en Rust):

- **Módulos y primitivas aceleradas en `src/multicloud_lakehouse/`:**
  - `src/multicloud_lakehouse/security.py`: importa `hash_pii_email_rs`, `hash_pii_batch`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos mediante `hash_pii_email`, `hash_pii_emails_batch`, `sanitize_csv_value` y `sanitize_csv_values_batch`) y consumidos por `src/multicloud_lakehouse/pipeline.py` para pseudonimización PII SHA-256 en lotes y sanitización CSV OWASP `CWE-1236`.
  - `src/multicloud_lakehouse/table_formats.py`: utiliza `orjson` (`OPT_SORT_KEYS`) si está instalado para calcular el hash UTF-8 determinístico de idempotencia de snapshots Delta/Iceberg.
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
  *(En macOS copiar `libportfolio_fast_core.dylib`. Para activar también `orjson`, instalar `pip install orjson`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si el binario nativo o `orjson` no están presentes (p. ej. contenedores rootless o CI sin toolchain Rust), el código revierte automáticamente a Python estándar (`hashlib`, validación `CWE-1236` y `json.dumps(..., ensure_ascii=False, sort_keys=True)`) sin requerir compilación externa. El estado activo se reporta automáticamente en `--json-summary` bajo `rust_acceleration` y mediante:
  ```powershell
  python -c "from multicloud_lakehouse.security import rust_acceleration_status; print(rust_acceleration_status())"
  multicloud-lakehouse --format both --json-summary
  ```

---

## Despliegue y carga en la nube

> **Cobertura nativa vs. portátil en este repositorio:** Este proyecto incluye **adaptadores SDK nativos para las 3 nubes** (`src/multicloud_lakehouse/storage.py` con `boto3`, `azure-storage-filedatalake` + `azure-identity` y `google-cloud-storage`) y **4 módulos Terraform productivos** (`terraform/modules/aws_lakehouse`, `azure_lakehouse`, `gcp_lakehouse` y `governance_catalog`). Los motores de cómputo y catálogo externo (Athena/EMR/Glue, Azure Databricks/Unity Catalog/Synapse, BigQuery BigLake/Dataproc) son **consumidores portátiles** que leen los mismos archivos Parquet + metadatos **Delta Lake** e **Iceberg v2 (UniForm)** sin duplicación física.

### Matriz de equivalencias Multi-Cloud

| Capacidad | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Soporte en el repo |
| :--- | :--- | :--- | :--- | :--- |
| **Storage Lakehouse (Bronze/Silver/Gold)** | Amazon S3 (`aws_s3_bucket`, SSE-KMS, 4 bloques públicos, Glacier IR 90d) | Azure Data Lake Storage Gen2 (`is_hns_enabled=true`, GRS, TLS 1.2+, acceso público deshabilitado) | Cloud Storage (`uniform_bucket_level_access=true`, `public_access_prevention=enforced`, Nearline 90d) | **Nativo** (Terraform + SDKs `boto3` / `azure-storage-filedatalake` / `google-cloud-storage`) |
| **Cómputo & Procesamiento Distribuido** | Amazon EMR / AWS Glue / EKS / Databricks on AWS | Azure Databricks / Synapse Spark / AKS | Dataproc / BigQuery BigLake / GKE | **Portátil** sobre Parquet + Delta/Iceberg v2 |
| **Warehouse, Catálogo & Gobierno** | AWS Glue Data Catalog + Lake Formation / Athena / Unity Catalog | Unity Catalog (Azure Databricks) + Microsoft Purview | BigLake Metastore + Dataplex + BigQuery External Tables | **Nativo** (`modules/governance_catalog` + `src/multicloud_lakehouse/catalog.py`) |
| **Identidad, IAM/OIDC & Secretos** | IAM OIDC / AWS SSO (`aws_iam_role.lakehouse_compute`) + KMS CMK + Secrets Manager | Entra ID User-Assigned Managed Identity (`id-lakehouse-<env>`) + RBAC `Storage Blob Data Contributor` + Key Vault | Service Account (`sa-lakehouse-<env>`) + Workload Identity Federation / ADC + `roles/storage.objectUser` + Secret Manager | **Nativo** (identidad federada sin llaves estáticas) |
| **IaC & Observabilidad** | Terraform `hashicorp/aws` + CloudWatch + CloudTrail | Terraform `hashicorp/azurerm` + Azure Monitor + Activity Logs | Terraform `hashicorp/google` + Cloud Monitoring + Cloud Audit Logs | **Nativo** (`terraform/main.tf` + `scripts/deploy_multicloud.ps1`) |

### Preparación previa y contenedores rootless

```powershell
# 1. Instalar extras nativos de las 3 nubes
pip install -e ".[aws,azure,gcp]"

# 2. Copiar plantillas de variables (nunca commitear credenciales reales)
Copy-Item .env.example .env
Copy-Item terraform\terraform.tfvars.example terraform\terraform.tfvars

# 3. Validar módulos Terraform (AWS + Azure + GCP + Catálogo) sin backend remoto
.\scripts\deploy_multicloud.ps1 -Action validate -Environment prod

# 4. Imagen OCI rootless (Podman / Docker)
podman build -t multicloud-lakehouse:latest -f Containerfile .
podman run --rm multicloud-lakehouse:latest --validate-multicloud
```

### Integración en AWS

**Nativo en el repo:** `terraform/modules/aws_lakehouse/main.tf` (S3 + KMS con rotación + bloqueo público + TLS-only + lifecycle Glacier IR 90d + `aws_iam_role.lakehouse_compute`) y cliente `boto3` (`src/multicloud_lakehouse/storage.py`).

1. **Autenticación federada (AWS SSO / OIDC, cero llaves estáticas):**
   ```powershell
   aws sso login --profile data-prod
   $env:AWS_PROFILE = "data-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verificar cuenta <AWS_ACCOUNT_ID> y rol asumido
   ```
2. **Aprovisionar el Lakehouse AWS con Terraform:**
   ```powershell
   # Despliegue completo multi-cloud (o focalizado en AWS con -target)
   terraform -chdir=terraform init -input=false
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.aws_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.aws_lakehouse -target=module.governance_catalog
   ```
3. **Cargar fuente inicial en `raw/` (cifrado SSE-KMS) y verificar salidas:**
   ```powershell
   $env:AWS_S3_BUCKET = "enterprise-lakehouse-aws-raw-<AWS_ACCOUNT_ID>"
   aws s3 cp data/sources/aws_s3/orders_aws.csv "s3://$env:AWS_S3_BUCKET/raw/orders_aws.csv" --sse aws:kms
   aws s3 ls "s3://$env:AWS_S3_BUCKET/raw/"
   ```
4. **Consumo portátil en AWS:** Registrar el prefijo `s3://$env:AWS_S3_BUCKET/gold/executive_cloud_kpis/` como tabla externa **Iceberg v2** en **AWS Glue Data Catalog / Amazon Athena** o como *External Location* en **Databricks Unity Catalog** sobre AWS usando el rol `module.aws_lakehouse.lakehouse_role_arn`.

### Integración en Microsoft Azure

**Nativo en el repo:** `terraform/modules/azure_lakehouse/main.tf` (Resource Group + ADLS Gen2 `is_hns_enabled=true` + filesystem `lakehouse` + User-Assigned Managed Identity `id-lakehouse-<env>` + rol `Storage Blob Data Contributor`) y `DefaultAzureCredential` + `DataLakeServiceClient` en `storage.py`.

1. **Autenticación federada con Microsoft Entra ID:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"
   az account show --query "{subscription:id, tenant:tenantId, user:user.name}"
   ```
2. **Aprovisionar ADLS Gen2 y Managed Identity con Terraform:**
   ```powershell
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.azure_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.azure_lakehouse -target=module.governance_catalog
   ```
3. **Cargar fuente JSONL inicial en `raw/` usando Entra ID (`--auth-mode login`, sin Access Keys):**
   ```powershell
   $env:AZURE_STORAGE_ACCOUNT = "stlakehouseazprod01"
   $env:AZURE_CONTAINER = "lakehouse"
   az storage fs file upload `
     --account-name $env:AZURE_STORAGE_ACCOUNT `
     --file-system $env:AZURE_CONTAINER `
     --source data/sources/azure_adls/orders_azure.jsonl `
     --path raw/orders_azure.jsonl `
     --auth-mode login --overwrite true
   ```
4. **Consumo portátil en Azure:** Montar la URI `abfss://lakehouse@stlakehouseazprod01.dfs.core.windows.net/` en **Azure Databricks (Unity Catalog)** mediante *Access Connector for Azure Databricks* (Managed Identity) o consultarla desde **Azure Synapse Serverless / Microsoft Fabric** con lectura directa Delta Lake.

### Integración en Google Cloud Platform (GCP)

**Nativo en el repo:** `terraform/modules/gcp_lakehouse/main.tf` (GCS con `uniform_bucket_level_access=true`, `public_access_prevention="enforced"`, Nearline 90d + Service Account `sa-lakehouse-<env>` con `roles/storage.objectUser`) y cliente `google-cloud-storage` en `storage.py`.

1. **Autenticación con Application Default Credentials (ADC) o Workload Identity Federation:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"
   gcloud auth application-default set-quota-project "<GCP_PROJECT_ID>"
   ```
2. **Aprovisionar bucket GCS y Service Account con Terraform:**
   ```powershell
   terraform -chdir=terraform plan -var-file=terraform.tfvars -target=module.gcp_lakehouse -target=module.governance_catalog
   terraform -chdir=terraform apply -var-file=terraform.tfvars -target=module.gcp_lakehouse -target=module.governance_catalog
   ```
3. **Cargar fuente CSV inicial en `raw/`:**
   ```powershell
   $env:GCP_PROJECT_ID = "<GCP_PROJECT_ID>"
   $env:GCP_GCS_BUCKET = "enterprise-lakehouse-gcp-raw-<GCP_PROJECT_ID>"
   gcloud storage cp data/sources/gcp_gcs/orders_gcp.csv "gs://$env:GCP_GCS_BUCKET/raw/orders_gcp.csv"
   gcloud storage ls "gs://$env:GCP_GCS_BUCKET/raw/"
   ```
4. **Consumo portátil en GCP:** Crear una tabla externa **BigQuery BigLake** sobre `gs://<GCP_GCS_BUCKET>/gold/executive_cloud_kpis/metadata/*.metadata.json` (Apache Iceberg v2) o exponer los archivos Parquet en **Dataplex / Dataproc**.

### Ejecución sincronizada Multi-Cloud (`EXECUTION_MODE=cloud`)

Una vez aprovisionadas y pobladas las 3 nubes (vía `.\scripts\deploy_multicloud.ps1 -Action plan -Environment prod -VarFile terraform.tfvars` y `-Action apply`), el motor Python ejecuta lectura real de `raw/` en **AWS S3 + Azure ADLS Gen2 + GCP GCS**, construye las capas `bronze/`, `silver/` y `gold/` en formato **Delta Lake + Iceberg v2** y sincroniza los artefactos con trazabilidad por proveedor (fallo rápido *fail-closed* si falta algún SDK o identidad):

```powershell
$env:EXECUTION_MODE = "cloud"
$env:TABLE_FORMAT_MODE = "both"
multicloud-lakehouse --mode cloud --format both --role data_engineer --json-summary
```

Consultar [docs/ARCHITECTURE_AND_DECISIONS.md](docs/ARCHITECTURE_AND_DECISIONS.md) (PrivateLink/ExpressRoute/Cloud Interconnect y DR/BCP) y [docs/COST_ESTIMATION.md](docs/COST_ESTIMATION.md) (impacto de egress cross-cloud).

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
