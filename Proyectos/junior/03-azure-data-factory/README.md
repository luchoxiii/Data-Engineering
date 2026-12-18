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
| **Validador estático `adf_validator.py` + Rust opcional** | Desplegar JSONs sin auditoría previa | Bloquea secretos o TLS débil antes de subir a Azure y acelera sanitización `CWE-1236` con `portfolio_fast_core`. |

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

## Despliegue y carga en la nube (Microsoft Azure: ADLS Gen2 + ADF + Azure SQL)

1. **Autenticarse y aprovisionar la infraestructura base endurecida (ADLS Gen2 con TLS 1.2, Key Vault RBAC, ADF con Managed Identity y Azure SQL Entra-only):**

   ```powershell
   az login
   .\scripts\setup_azure.ps1 `
     -ResourceGroup "rg-retail-adf-dev" `
     -StorageAccount "stretailadfdev01" `
     -DataFactoryName "adf-retail-dev-01" `
     -KeyVaultName "kv-retail-adf-dev" `
     -SqlServerName "sql-retail-adf-dev" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

2. **Subir el CSV de entrada (`data/source/sales_daily.csv`) a ADLS Gen2 (`landing/sales`) usando Entra ID (espere ~60 s tras asignar RBAC):**

   ```powershell
   az storage fs directory create `
     --name "landing/sales" `
     --file-system datalake `
     --account-name "stretailadfdev01" `
     --auth-mode login

   az storage fs file upload `
     --source "data/source/sales_daily.csv" `
     --path "landing/sales/sales_daily.csv" `
     --file-system datalake `
     --account-name "stretailadfdev01" `
     --auth-mode login `
     --overwrite
   ```

3. **Inicializar el esquema en Azure SQL Database y otorgar permisos a la Managed Identity de ADF:**

   ```powershell
   sqlcmd -S "sql-retail-adf-dev.database.windows.net" -d "sqldb-retail-dw" `
     --authentication-method=ActiveDirectoryDefault `
     -i sql/01_schema_azure_sql.sql
   ```

   Luego habilitar la identidad administrada de ADF dentro de `sqldb-retail-dw`:

   ```sql
   CREATE USER [adf-retail-dev-01] FROM EXTERNAL PROVIDER;
   ALTER ROLE db_datareader ADD MEMBER [adf-retail-dev-01];
   ALTER ROLE db_datawriter ADD MEMBER [adf-retail-dev-01];
   GRANT EXECUTE ON SCHEMA::adf TO [adf-retail-dev-01];
   ```

4. **Validar y desplegar automáticamente los artefactos declarativos (`adf/`) en Azure Data Factory:**

   ```powershell
   adf-pipeline --validate-adf

   .\scripts\deploy_adf_artifacts.ps1 `
     -ResourceGroup "rg-retail-adf-dev" `
     -DataFactoryName "adf-retail-dev-01" `
     -StorageAccount "stretailadfdev01" `
     -KeyVaultName "kv-retail-adf-dev" `
     -SqlServerFqdn "sql-retail-adf-dev.database.windows.net" `
     -SqlDatabaseName "sqldb-retail-dw"
   ```

5. **Disparar una corrida parametrizada de carga (formato JSON requerido por Azure CLI) y monitorear:**

   ```powershell
   $params = '{"targetContainer":"datalake","sourceFolderPath":"landing/sales","sourceFileName":"sales_daily.csv","processingDate":"2025-02-28"}'
   az datafactory pipeline create-run `
     --resource-group "rg-retail-adf-dev" `
     --factory-name "adf-retail-dev-01" `
     --name "pl_ingest_sales_to_sql" `
     --parameters $params
   ```

   Verificar los resultados en `adf.sales_curated`, `adf.sales_quarantine` y `adf.pipeline_runs` ejecutando `sql/02_analytics_queries.sql` en Azure SQL.

6. **Limpieza total al terminar las pruebas:**

   ```powershell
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

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
