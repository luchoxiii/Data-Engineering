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

## Despliegue y carga en la nube (Azure Databricks, AWS Databricks y GCP Databricks + Unity Catalog)

El bundle [databricks.yml](databricks.yml) soporta las 3 nubes de forma nativa usando **Unity Catalog Shared Access Mode (`USER_ISOLATION`)**, **Volumes administrados** (`/Volumes/<catalog>/bronze/landing`) y targets dedicados (`dev-azure`, `dev-aws`, `dev-gcp`, `prod-azure`, `prod-aws`, `prod-gcp`) sin URLs ni secretos hardcodeados.

1. **Inicializar Unity Catalog (catálogo, esquemas, Volumes, tablas Delta base, `SET MASK` y RBAC):**
   - Validar localmente primero: `lakehouse-etl --validate-governance`.
   - Ejecutar `sql/01_unity_catalog_governance.sql` en un **Databricks SQL Warehouse** (si tu metastore exige almacenamiento por catálogo, agregar `MANAGED LOCATION` en `CREATE CATALOG` con `abfss://` en Azure, `s3://` en AWS o `gs://` en GCP).

2. **Autenticar Databricks CLI con OAuth en tu nube destino (sin tokens PAT `dapi...`):**

   ```powershell
   # Azure Databricks:
   databricks auth login --host "https://adb-<workspace-id>.<rand>.azuredatabricks.net"
   # AWS Databricks:
   databricks auth login --host "https://<deployment>.cloud.databricks.com"
   # GCP Databricks:
   databricks auth login --host "https://<deployment>.gcp.databricks.com"
   ```

3. **Subir los archivos CSV de landing (opción portátil por Unity Catalog Volume — idéntica en Azure, AWS y GCP):**

   ```powershell
   databricks fs cp data/landing/retail_orders_batch_1.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_1.csv --overwrite
   databricks fs cp data/landing/retail_orders_batch_2.csv dbfs:/Volumes/retail_lakehouse_dev/bronze/landing/retail_orders_batch_2.csv --overwrite
   ```

   *(Alternativa External Location por nube, sobrescribiendo `--var="landing_path=..."`:*
   - *Azure ADLS Gen2:* `az storage fs file upload --auth-mode login ...` y `--var="landing_path=abfss://datalake@<storage>.dfs.core.windows.net/landing/orders"`
   - *AWS S3:* `aws s3 cp data/landing/ s3://<bucket>/landing/orders/ --recursive --sse AES256` y `--var="landing_path=s3://<bucket>/landing/orders"` *(Unity Catalog exige `s3://`, no `s3a://`)*
   - *GCP GCS:* `gcloud storage cp data/landing/*.csv gs://<bucket>/landing/orders/` y `--var="landing_path=gs://<bucket>/landing/orders"`*)*

4. **Validar, desplegar y ejecutar el Job Medallion según tu nube:**

   ```powershell
   # Azure Databricks
   databricks bundle validate -t dev-azure
   databricks bundle deploy -t dev-azure
   databricks bundle run medallion_retail_job -t dev-azure

   # AWS Databricks (usa m5d.large + aws_attributes)
   databricks bundle validate -t dev-aws
   databricks bundle deploy -t dev-aws
   databricks bundle run medallion_retail_job -t dev-aws

   # GCP Databricks (usa n2-standard-4 + gcp_attributes)
   databricks bundle validate -t dev-gcp
   databricks bundle deploy -t dev-gcp
   databricks bundle run medallion_retail_job -t dev-gcp
   ```

   *(Para producción usar `-t prod-azure`, `-t prod-aws` o `-t prod-gcp`; asegurate de ejecutar el Job como un Service Principal miembro de `etl_service_principals` para que `02_silver_cleaning.py` calcule hashes SHA-256 reales de los emails de Bronze.)*

5. **Verificar tablas Gold (`daily_sales_summary` y `category_performance`), historial Delta y Time Travel:**
   Ejecutar las consultas de `sql/02_gold_analytics_queries.sql` en Databricks SQL Warehouse (`DESCRIBE HISTORY`, `VERSION AS OF 0`, métricas diarias y rendimiento por categoría).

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
