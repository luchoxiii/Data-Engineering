# 03. Integración con Azure Data Factory

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline de integración parametrizado con **Azure Data Factory (ADF)**, **Azure Data Lake Storage Gen2 (ADLS Gen2)** y **Azure SQL Database**, diseñado con controles de seguridad **OWASP (Top 10 / ASVS / Container Security)** y soporte completo para desarrollo local con **Podman** o **Docker**.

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

## Aprovisionamiento y limpieza en Azure

```powershell
# Crear Resource Group, ADLS Gen2 (TLS 1.2), Key Vault (RBAC) y ADF (Managed Identity)
.\scripts\setup_azure.ps1 `
  -ResourceGroup "rg-retail-adf-dev" `
  -StorageAccount "stretailadfdev01" `
  -DataFactoryName "adf-retail-dev-01" `
  -KeyVaultName "kv-retail-adf-dev"

# Eliminar todos los recursos al finalizar las pruebas
.\scripts\cleanup_azure.ps1 -ResourceGroup "rg-retail-adf-dev"
```

## Pruebas (funcionales + suite OWASP)

```powershell
pytest -v
```

## Costos estimados y monitoreo

- **Azure Data Factory:** ~\$1 por cada 1.000 ejecuciones de actividad; con pruebas diarias de portafolio el costo mensual es < \$1 USD.
- **ADLS Gen2 (Standard LRS):** ~\$0.018 por GB/mes.
- **Azure SQL Database (Basic / Serverless):** desde ~\$5/mes (o nivel gratuito de Azure SQL Database con 100.000 vCore-segundos/mes).
- **Monitoreo:** consultar `adf.pipeline_runs` (`sql/02_analytics_queries.sql`) y la pestaña *Monitor* de ADF Studio.
