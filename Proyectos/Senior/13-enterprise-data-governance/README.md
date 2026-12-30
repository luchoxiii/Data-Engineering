# 13. Gobierno y Calidad de Datos Empresarial (Unity Catalog + Purview + Dataplex + dbt + Great Expectations)

> **Idioma / Language:** **Español** | [English](README.en.md)

Plataforma **Nivel Senior** de **Gobierno y Calidad de Datos Empresarial** que centraliza el inventario de datasets y propietarios, glosario de negocio, clasificación de sensibilidad PII, suites de calidad **Great Expectations**, linaje de datos a nivel dataset y columna, control de acceso **RBAC/ABAC Deny-by-Default** con enmascaramiento dinámico, auditoría de retención (GDPR/LGPD/SOX) y reportes automatizados de cumplimiento.

---

## Tipo de arquitectura

**Plataforma de Gobierno y Calidad de Datos Multi-Catálogo (Unity Catalog + Microsoft Purview + GCP Dataplex + Great Expectations + dbt Quality Gates + Linaje Columna-a-Columna + RBAC/ABAC)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Catálogo, Glosario & Políticas Declarativas YAML"]
        YAML["Catálogo / Glosario / Políticas YAML<br/>(datasets_inventory · business_glossary · access_matrix)"]
        DATA["Datasets Corporativos Clasificados<br/>(RESTRICTED_PII · CONFIDENTIAL · INTERNAL)"]
    end

    subgraph TB2["Trust Boundary 2: Calidad Great Expectations & Linaje DAG"]
        DQ["Great Expectations DQ Ponderado por Volumen<br/>(Completitud · Unicidad · Validez · Freshness Horaria)"]
        LIN["Grafo de Linaje DAG Acíclico<br/>(Dataset & Columna · Upstream/Downstream)"]
    end

    subgraph TB3["Trust Boundary 3: RBAC/ABAC, Purga GDPR & Auditoría WORM"]
        RBAC["RBAC/ABAC Deny-by-Default & Dynamic Masking<br/>(5 Roles · Enmascaramiento PII en Tiempo Real)"]
        GDPR["Purga GDPR / Retención SOX<br/>(OS Lock + CAS + Respaldo .bak Atómico)"]
        WORM["Triggers de Auditoría WORM<br/>(audit_access_log Inmutable · SQLite WAL)"]
    end

    subgraph TB4["Trust Boundary 4: Catálogos Cloud & Reportes de Cumplimiento"]
        CLOUD["Databricks Unity Catalog / Azure Purview / GCP Dataplex<br/>(SET MASK · Sensitivity Labels · AutoDQ · dbt)"]
        REP["Reportes de Cumplimiento<br/>(JSON Summary · CSV Sanitizado CWE-1236)"]
    end

    YAML --> DQ
    DATA --> DQ
    YAML --> LIN
    DQ --> RBAC
    LIN --> RBAC
    RBAC --> GDPR
    RBAC --> WORM
    GDPR --> WORM
    RBAC --> CLOUD
    WORM --> REP
    CLOUD --> REP
```

---

## Entregables implementados

- **Catálogo, Glosario y Linaje (`catalog/`):**
  - `datasets_inventory.yaml`: 4 datasets con propietario, steward, descripción, clasificación (`RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL`), retención, SLA y mapeo a Unity Catalog, Purview y Dataplex.
  - `business_glossary.yaml`: 6 términos corporativos con fórmulas, stewards y datasets vinculados.
  - `lineage_graph.yaml`: linaje acíclico con transformaciones y mapeos columna-a-columna (`customer_email → customer_email_sha`).
- **Calidad de Datos (`expectations/enterprise_suites.yaml` + `src/data_governance/quality_engine.py`):** suites compatibles con Great Expectations (`not_null`, `unique`, `in_set`, `between`, `match_regex`, `not_match_regex`, `row_count`), detección de violaciones de retención GDPR/SOX y sanitización `CWE-1236` acelerada con Rust `portfolio_fast_core` (+ fallback Python puro).
- **Gobierno, Accesos y Políticas (`policies/` + `docs/GOVERNANCE_POLICIES.md`):**
  - `access_matrix.yaml`: matriz RBAC/ABAC `Deny-by-Default` (`data_steward`, `data_engineer`, `privacy_officer`, `bi_analyst`, `compliance_auditor`) + enmascaramiento dinámico de PII y auditoría inmutable (`audit_access_log`).
- **Blueprints Multi-Plataforma (`platforms/` + `dbt/`):**
  - `platforms/unity_catalog_grants.sql` (`CREATE FUNCTION mask_pii_email`, `SET MASK`, `SET TAGS`, `GRANT`).
  - `platforms/purview_classification.json` (etiquetas de sensibilidad, clasificadores regex y colecciones RBAC).
  - `platforms/dataplex_dq_spec.yaml` (Google Cloud Dataplex Auto Data Quality ruleset).
  - `dbt/models/schema.yml` (metadatos de owner/classification/retention + tests dbt).

---

## Ejecución local reproducible

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar 13 controles de gobierno, catálogo, Great Expectations, cloud y OWASP
governance-platform --validate-governance

# 2. Ejecutar auditoría completa de calidad, retención y generar reportes de cumplimiento
governance-platform --json-summary

# 3. Consultar linaje upstream, impacto downstream y columnas de un dataset
governance-platform --lineage orders_silver

# 4. Ejecutar pruebas funcionales y seguridad OWASP
pytest -q
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) para las operaciones de cumplimiento, pseudonimización PII y exportación segura de reportes:

- **Módulos y primitivas aceleradas en `src/data_governance/`:**
  - `src/data_governance/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos mediante `hash_pii_value`, `sanitize_csv_value` y `sanitize_csv_values_batch`), consumidos por `src/data_governance/pipeline.py` para sanitizar en lote los CSV de reportes de cumplimiento, datasets retenidos y cuarentenas (`CWE-1236`) junto con hashing determinístico SHA-256 de PII.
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
- **Fallback automático a Python puro y verificación en runtime:** Si el binario nativo no está instalado (p. ej. contenedores OCI rootless o CI sin toolchain Rust), el módulo utiliza automáticamente la implementación equivalente en Python puro (`hashlib` + sanitización `CWE-1236`) sin requerir compilación externa. El estado activo se reporta en `--json-summary` bajo `rust_acceleration` y mediante:
  ```powershell
  python -c "from data_governance.security import rust_acceleration_status; print(rust_acceleration_status())"
  governance-platform --json-summary
  ```

---

## Despliegue y carga en la nube

> **Cobertura nativa vs. portátil en este repositorio:** Este proyecto incluye **blueprints nativos y despliegue automatizado** (`scripts/deploy_governance.ps1`) para **Databricks Unity Catalog** (`platforms/unity_catalog_grants.sql` — desplegable sobre **AWS, Azure o GCP**), **Microsoft Purview** (`platforms/purview_classification.json`) y **Google Cloud Dataplex Auto Data Quality** (`platforms/dataplex_dq_spec.yaml`), además de modelos y tests **dbt** (`dbt/profiles.yml`, `dbt/models/schema.yml`) y suites **Great Expectations** (`expectations/enterprise_suites.yaml`). Para stacks nativos de **AWS** fuera de Databricks, se documenta la equivalencia portátil directa con **AWS Glue Data Catalog + AWS Lake Formation + Amazon Macie + AWS Glue Data Quality**.

### Matriz de equivalencias Multi-Cloud

| Capacidad | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Soporte en el repo |
| :--- | :--- | :--- | :--- | :--- |
| **Catálogo Central & Metadatos** | Databricks Unity Catalog (sobre AWS) / AWS Glue Data Catalog | Microsoft Purview (`purview_classification.json`) + Unity Catalog (Azure Databricks) | Google Cloud Dataplex (`dataplex_dq_spec.yaml`) + Data Catalog | **Nativo** (Unity Catalog, Purview, Dataplex) · **Portátil** (AWS Glue) |
| **Calidad de Datos (DQ Gates)** | AWS Glue Data Quality (DQDL) / Great Expectations en EMR·Glue + dbt | Great Expectations en Azure Databricks / Purview Data Quality + dbt | Dataplex Auto Data Quality (`platforms/dataplex_dq_spec.yaml`) + dbt | **Nativo** (`expectations/enterprise_suites.yaml`, `dataplex_dq_spec.yaml`, `dbt/`) |
| **RBAC / ABAC & Enmascaramiento PII** | Unity Catalog `SET MASK`/`SET TAGS` (`unity_catalog_grants.sql`) / AWS Lake Formation LF-Tags + Cell Filtering | Microsoft Purview Sensitivity Labels (`RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL`) + Unity Catalog | Dataplex Policy Tags (BigQuery Column-Level Security & Dynamic Data Masking) | **Nativo** (`policies/access_matrix.yaml`, `unity_catalog_grants.sql`, `purview_classification.json`) |
| **Descubrimiento PII & Linaje** | Amazon Macie (regex PII) + Unity Catalog Lineage / OpenLineage | Microsoft Purview Custom Classifiers + Lineage | Cloud DLP / Sensitive Data Protection + Dataplex Data Lineage API | **Nativo** (`catalog/lineage_graph.yaml`, `purview_classification.json`) · **Portátil** (Macie / Cloud DLP) |
| **IAM, OIDC, KMS & Secretos** | IAM OIDC / AWS SSO + KMS CMK + Secrets Manager | Entra ID / Managed Identity + Key Vault (CMEK) | Workload Identity Federation / ADC + Cloud KMS (CMEK) + Secret Manager | **Nativo** (cero credenciales estáticas en Git) |
| **IaC & Auditoría de Cumplimiento** | Terraform + CloudTrail + Audit Logs | Terraform + Azure Monitor + Purview Audit | Terraform + Cloud Audit Logs + BigQuery Export | **Nativo** (`scripts/deploy_governance.ps1`, `docs/GOVERNANCE_POLICIES.md`) |

### Validación previa y contenedor rootless

```powershell
# 1. Instalar extras opcionales de Great Expectations y dbt
pip install -e ".[ge,dbt]"

# 2. Dry-Run validado contra CWE-78 en las 3 plataformas soportadas por deploy_governance.ps1
.\scripts\deploy_governance.ps1 -Platform unity-catalog -TargetName enterprise_prod_catalog -DryRun
.\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod -DryRun
.\scripts\deploy_governance.ps1 -Platform dataplex -TargetName enterprise-governance-lake -DryRun

# 3. Contenedor rootless (Podman / Docker)
podman build -t enterprise-data-governance:latest -f Containerfile .
podman run --rm enterprise-data-governance:latest --validate-governance
```

### Integración en AWS

**Nativo (Unity Catalog sobre AWS) + Portátil (AWS Glue Data Catalog / Lake Formation / Macie):**

1. **Autenticación federada en AWS y Databricks Workspace (OAuth/OIDC):**
   ```powershell
   aws sso login --profile governance-prod
   $env:AWS_PROFILE = "governance-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verificar cuenta <AWS_ACCOUNT_ID>

   # Autenticación OAuth U2M en Databricks sobre AWS (sin PATs hardcodeados)
   databricks auth login --host "https://<aws-workspace>.cloud.databricks.com"
   ```
2. **Desplegar catálogo, funciones `mask_pii_email`/`mask_pii_phone`, etiquetas y matriz RBAC en Unity Catalog:**
   ```powershell
   .\scripts\deploy_governance.ps1 `
     -Platform unity-catalog `
     -TargetName enterprise_prod_catalog `
     -DatabricksWarehouseId "<DATABRICKS_SQL_WAREHOUSE_ID>"
   ```
3. **Equivalencia portátil AWS-nativa (Glue Data Catalog + Lake Formation LF-Tags + Macie):**
   ```powershell
   # Crear base de datos en AWS Glue y LF-Tags equivalentes a catalog/datasets_inventory.yaml
   aws glue create-database --database-input '{"Name":"enterprise_prod_catalog"}'
   aws lakeformation create-lf-tag --tag-key classification --tag-values RESTRICTED_PII CONFIDENTIAL INTERNAL

   # Aplicar LF-Tag a la tabla PII y activar inspección Amazon Macie sobre el bucket Bronze
   aws lakeformation add-lf-tags-to-resource `
     --resource '{"Table":{"DatabaseName":"enterprise_prod_catalog","Name":"crm_customers_raw"}}' `
     --lf-tags '[{"TagKey":"classification","TagValues":["RESTRICTED_PII"]}]'
   ```
4. **Ejecutar quality gates dbt contra RDS/Aurora PostgreSQL o Redshift (credenciales vía Secrets Manager):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<rds-endpoint>.<region>.rds.amazonaws.com"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = aws secretsmanager get-secret-value --secret-id "governance/prod/postgres" --query SecretString --output text
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Integración en Microsoft Azure

**Nativo en el repo:** `platforms/purview_classification.json` (etiquetas `RESTRICTED_PII`, `CONFIDENTIAL`, `INTERNAL`, clasificadores regex y colecciones RBAC), `platforms/unity_catalog_grants.sql` (para **Azure Databricks**) y `scripts/deploy_governance.ps1 -Platform purview`.

1. **Autenticación federada con Microsoft Entra ID:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"
   ```
2. **Verificar la cuenta de Microsoft Purview y desplegar las clasificaciones del repositorio:**
   ```powershell
   .\scripts\deploy_governance.ps1 -Platform purview -TargetName purview-enterprise-prod

   # Registrar colección y cargar manifiesto platforms/purview_classification.json vía Entra ID
   az purview account show --name purview-enterprise-prod --resource-group rg-governance-prod
   ```
3. **Aplicar masking dinámico y RBAC en Azure Databricks Unity Catalog (opcional si coexisten):**
   ```powershell
   databricks auth login --host "https://adb-<workspace-id>.azuredatabricks.net"
   .\scripts\deploy_governance.ps1 `
     -Platform unity-catalog `
     -TargetName enterprise_prod_catalog `
     -DatabricksWarehouseId "<DATABRICKS_SQL_WAREHOUSE_ID>"
   ```
4. **Ejecutar quality gates dbt sobre Azure Database for PostgreSQL Flexible Server (secretos en Azure Key Vault):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<pg-governance-prod>.postgres.database.azure.com"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = az keyvault secret show --vault-name "<kv-governance-prod>" --name "postgres-password" --query value -o tsv
   dbt build --project-dir dbt --profiles-dir dbt
   ```

### Integración en Google Cloud Platform (GCP)

**Nativo en el repo:** `platforms/dataplex_dq_spec.yaml` (reglas `UNIQUENESS`, `COMPLETENESS`, `VALIDITY` regex/range, `CONSISTENCY` sobre `orders_silver`) y `scripts/deploy_governance.ps1 -Platform dataplex`.

1. **Autenticación federada (ADC / Workload Identity Federation) y selección de proyecto:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"
   ```
2. **Aprovisionar Lake/Zone en Dataplex (si aún no existen) y desplegar el scan Auto Data Quality:**
   ```powershell
   gcloud dataplex lakes create enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   gcloud dataplex zones create silver-zone --lake=enterprise-governance-lake --location=us-central1 --type=CURATED --resource-location-type=SINGLE_REGION

   # Desplegar platforms/dataplex_dq_spec.yaml vía script endurecido
   .\scripts\deploy_governance.ps1 `
     -Platform dataplex `
     -TargetName enterprise-governance-lake `
     -GcpProjectId "<GCP_PROJECT_ID>" `
     -GcpRegion us-central1
   ```
3. **Disparar escaneo AutoDQ y verificar cumplimiento en Dataplex / BigQuery Policy Tags:**
   ```powershell
   gcloud dataplex datascans run enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   gcloud dataplex datascans jobs list --datascan=enterprise-governance-lake --location=us-central1 --project="<GCP_PROJECT_ID>"
   ```
4. **Quality gates dbt en Cloud SQL for PostgreSQL (secretos en Secret Manager):**
   ```powershell
   $env:DBT_TARGET = "prod"
   $env:POSTGRES_HOST = "<cloudsql-private-ip>"
   $env:POSTGRES_USER = "gov_user"
   $env:POSTGRES_DB = "enterprise_governance"
   $env:POSTGRES_SSLMODE = "require"
   $env:POSTGRES_PASSWORD = gcloud secrets versions access latest --secret="governance-postgres-password" --project="<GCP_PROJECT_ID>"
   dbt build --project-dir dbt --profiles-dir dbt
   ```

> **Política *fail-closed*:** Ejecutar con `GOVERNANCE_MODE=cloud` en `.env` exige conectividad y SDKs reales en nube (sin fallback silencioso a SQLite). Ver políticas de retención GDPR/LGPD/SOX y matriz de roles en [docs/GOVERNANCE_POLICIES.md](docs/GOVERNANCE_POLICIES.md).

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
