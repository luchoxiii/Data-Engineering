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

## Gobierno con Unity Catalog (`sql/01_unity_catalog_governance.sql`)

| Rol / Principal | `bronze` | `silver` | `gold` | Enmascaramiento PII |
| :--- | :---: | :---: | :---: | :--- |
| `data_engineers` | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | `SELECT`, `MODIFY`, `CREATE` | Hash SHA-256 completo |
| `data_analysts` | Sin acceso | `SELECT` | `SELECT` | Enmascarado (`mask_email_hash`) |
| `bi_service_principal` | Sin acceso | Sin acceso | `SELECT` | Solo métricas agregadas |

## Controles de seguridad OWASP incluidos

- **A01 (`CWE-22`):** `safe_table_path()` bloquea Path Traversal en rutas de tablas Delta; RBAC de mínimo privilegio por esquema en Unity Catalog.
- **A02 (PII & Secrets):** emails hasheados con `SHA-256` en Silver (y enmascarados también en cuarentena); `validate_governance_artifacts()` detecta fugas de tokens `dapi...` o `AccountKey=` en `databricks.yml` y SQL.
- **A03 (`CWE-20`, `CWE-1236`):** validación regex de identificadores Unity Catalog y sanitización contra CSV Formula Injection (incluyendo espacios previos).
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` y `MAX_FIELD_LENGTHS`; `Containerfile` no-root (`appuser`, UID `10001`).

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

## Despliegue y carga en la nube (Azure Databricks + ADLS Gen2 + Unity Catalog)

1. **Subir los archivos de entrada (`landing/orders`) a Azure Data Lake Storage Gen2 (Entra ID, sin account keys):**

   ```powershell
   az login
   az storage fs directory create `
     --name "landing/orders" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login

   az storage fs file upload `
     --source "data/landing/retail_orders_batch_1.csv" `
     --path "landing/orders/retail_orders_batch_1.csv" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login `
     --overwrite

   az storage fs file upload `
     --source "data/landing/retail_orders_batch_2.csv" `
     --path "landing/orders/retail_orders_batch_2.csv" `
     --file-system datalake `
     --account-name "stretaildev01" `
     --auth-mode login `
     --overwrite
   ```

2. **Aplicar gobierno en Unity Catalog (catálogo, esquemas `bronze`/`silver`/`gold`, RBAC y `mask_email_hash`):**
   - Primero validar localmente que no haya secretos ni configuraciones inseguras: `lakehouse-etl --validate-governance`.
   - Ejecutar `sql/01_unity_catalog_governance.sql` en un **Databricks SQL Warehouse** con un usuario administrador de Unity Catalog (actualizando el nombre de catálogo y grupos si corresponde).

3. **Autenticar Databricks CLI con OAuth (sin tokens PAT `dapi...` hardcodeados):**

   ```powershell
   databricks auth login --host "https://<tu-workspace>.azuredatabricks.net"
   ```

4. **Validar, desplegar y ejecutar el Job Medallion con Databricks Asset Bundle (`databricks.yml`):**

   ```powershell
   # Validar el bundle y los parámetros de los notebooks PySpark
   databricks bundle validate -t dev

   # Desplegar el workflow (01_bronze_ingestion -> 02_silver_cleaning -> 03_gold_aggregations)
   databricks bundle deploy -t dev

   # Ejecutar el job de carga Medallion en Azure Databricks
   databricks bundle run medallion_retail_job -t dev
   ```

   *(Para producción, usar `-t prod` y sobreescribir la ruta ADLS si difiere: `databricks bundle deploy -t prod --var="adls_landing_path=abfss://datalake@<tu-storage>.dfs.core.windows.net/landing/orders"`.)*

5. **Verificar tablas Gold, historial Delta y Time Travel en Databricks SQL Warehouse:**
   Ejecutar las consultas de `sql/02_gold_analytics_queries.sql` (`DESCRIBE HISTORY`, `VERSION AS OF 0`, métricas diarias y rendimiento por categoría).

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
