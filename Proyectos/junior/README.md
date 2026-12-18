# Proyectos Junior — Portafolio de Data Engineering (`01`–`05`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **5 proyectos fundacionales (Nivel Junior)** de Ingeniería de Datos, diseñados con estándares de producción: arquitectura modular, idempotencia verificada, calidad y gobierno de datos, controles de seguridad **OWASP Top 10 / CWE**, pruebas automatizadas (`pytest -W error`) y **100% reproducibles tanto en Docker como en Podman** mediante `Containerfile` rootless (`USER appuser`, UID `10001`) y Compose endurecido.

---

## Mapa arquitectónico de los 5 proyectos

```mermaid
flowchart TB
    P1["01. Retail ETL<br/>Batch ETL Clásico + Quarantine + UPSERT"]
    P2["02. GCP Data Lake<br/>Data Lake Multi-Zona Raw/Processed + BigQuery ELT"]
    P3["03. Azure Data Factory<br/>Integración Orquestada Cloud-Native (ADF + ADLS Gen2 + Azure SQL)"]
    P4["04. Retail Data Warehouse<br/>Kimball Star Schema + Watermark Incremental + BI"]
    P5["05. Multi-API Ingestion<br/>Hub Fan-In / Adapter + Bulkhead + Gateway Anti-SSRF"]

    P1 --> P2 --> P3 --> P4 --> P5
```

---

## Resumen comparativo: qué hace cada proyecto, qué arquitectura usa y por qué

| # | Proyecto | Qué hace | Arquitectura utilizada | Por qué se eligió esta arquitectura | Contenedor / Orquestación local |
| :-: | :--- | :--- | :--- | :--- | :--- |
| **01** | [01-retail-etl](01-retail-etl/README.md) | Ingiere múltiples CSV de ventas minoristas, valida esquema y tipos, aísla filas corruptas en cuarentena y carga registros limpios en PostgreSQL con auditoría de corridas. | **Batch ETL Clásico por capas** (`Extract → Transform & Quality → Load`) + **Dead-Letter / Quarantine** + **UPSERT idempotente**. | Ideal para ingestas tabulares periódicas donde se requiere validar calidad estricta *antes* de escribir en una base relacional, garantizando re-ejecuciones sin duplicados (`ON CONFLICT DO UPDATE`) y trazabilidad (`retail.etl_runs`). | `Containerfile` + `docker-compose.yml` (**Docker** y **Podman**) |
| **02** | [02-gcp-data-lake](02-gcp-data-lake/README.md) | Organiza archivos CSV/JSON crudos en zona `raw/`, los valida y convierte a **Parquet Snappy** particionado estilo Hive en `processed/` y los expone en **BigQuery** (tabla externa y nativa). | **Data Lake Multi-Zona (`Raw / Processed`) + Lake-to-Warehouse (ELT Serverless en GCP)**. | Desacopla el almacenamiento económico e inmutable en Object Storage (GCS) del cómputo analítico serverless (BigQuery), reduciendo costos de escaneo mediante particionado Hive (`category/order_year/order_month`) y preservando los archivos originales. | `Containerfile` (**Docker** y **Podman**) + modo local sin costo GCP |
| **03** | [03-azure-data-factory](03-azure-data-factory/README.md) | Pipeline parametrizado de integración en **Azure Data Factory (ADF)** que mueve CSV desde landing a **ADLS Gen2**, valida calidad y consolida mediante `MERGE` en **Azure SQL Database**. | **Integración Orquestada Cloud-Native (ELT Parametrizado: Landing → ADLS Gen2 Raw → SQL Staging → MERGE Curated)**. | Separa el movimiento declarativo de datos (pipelines/datasets JSON en ADF) del almacenamiento jerárquico y la consolidación transaccional (`usp_merge_sales_from_staging`), habilitando reprocesos determinísticos por `processingDate` sin credenciales embebidas. | `Containerfile` + `docker-compose.yml` con Azurite (**Docker** y **Podman**) |
| **04** | [04-retail-data-warehouse](04-retail-data-warehouse/README.md) | Construye un Data Warehouse analítico minorista con 4 dimensiones, tabla de hechos de ventas, claves sustitutas (`*_sk`), carga incremental por watermark, hash PII y vistas listas para Power BI. | **Data Warehouse Dimensional — Esquema Estrella (Kimball Star Schema)** + **Watermark Incremental** + **Capa Semántica BI**. | Optimiza consultas OLAP (agregaciones y joins de 1 salto entre hechos y dimensiones) frente a modelos operacionales 3NF, manteniendo integridad referencial y evitando reprocesar históricos completos en cada corrida. | `Containerfile` + `docker-compose.yml` con PostgreSQL 16 (**Docker** y **Podman**) |
| **05** | [05-multi-api-ingestion](05-multi-api-ingestion/README.md) | Consume 3 APIs REST heterogéneas (clima Open-Meteo, tipos de cambio Frankfurter y catálogo paginado DummyJSON), normaliza al contrato `UnifiedRecord` y persiste en SQLite, PostgreSQL o BigQuery. | **Hub de Ingesta Multi-Fuente Desacoplado (Fan-In / Adapter)** + **Bulkhead (Aislamiento de Fallos)** + **Gateway HTTP Anti-SSRF**. | Permite integrar fuentes REST con esquemas y paginación distintos sin acoplamiento entre conectores, asegurando que el fallo o timeout de una API externa nunca bloquee la ingesta ni persistencia del resto. | `Containerfile` + `docker-compose.yml` con PostgreSQL 16 (**Docker** y **Podman**) |

---

## Detalle por proyecto

### 01. Pipeline ETL de Ventas Minoristas ([ES](01-retail-etl/README.md) | [EN](01-retail-etl/README.en.md))
- **Objetivo:** Procesar lotes CSV de ventas minoristas aplicando limpieza, cálculo de importes netos, deduplicación por `transaction_id`, aislamiento de registros inválidos con motivo (`rejection_reason`) y carga idempotente en PostgreSQL.
- **Arquitectura y justificación:** **Batch ETL Clásico modular** (`extract.py`, `transform.py`, `load.py`, `pipeline.py`). Separar extracción, calidad y carga simplifica las pruebas unitarias, evita contaminar la base destino con datos defectuosos y permite re-ejecutar lotes completos de forma segura mediante `UPSERT`.

### 02. Data Lake Básico en GCP ([ES](02-gcp-data-lake/README.md) | [EN](02-gcp-data-lake/README.en.md))
- **Objetivo:** Construir un Data Lake reproducible en Google Cloud Platform (`raw/` inmutable + `processed/` en Parquet particionado con PyArrow + tablas externa y nativa en BigQuery) con un backend local equivalente (`STORAGE_MODE=local`) para pruebas sin costo.
- **Arquitectura y justificación:** **Data Lake Multi-Zona + ELT Serverless**. El patrón `raw → processed` garantiza linaje y capacidad de reprocesamiento completo ante cambios de reglas, mientras que Parquet columnar con particionamiento Hive minimiza bytes leídos y costos en BigQuery.

### 03. Integración con Azure Data Factory ([ES](03-azure-data-factory/README.md) | [EN](03-azure-data-factory/README.en.md))
- **Objetivo:** Orquestar de forma parametrizada la ingesta de ventas con artefactos reales de **Azure Data Factory** (Linked Services con Managed Identity, Datasets, Pipeline y Schedule Trigger), almacenamiento en **ADLS Gen2** y consolidación `MERGE` en **Azure SQL**.
- **Arquitectura y justificación:** **ELT Orquestado Cloud-Native Parametrizado**. Al externalizar rutas y fechas (`processingDate`) en artefactos declarativos y autenticar con Managed Identity + Key Vault, el pipeline es auditable, repetible y libre de secretos estáticos.

### 04. Data Warehouse Minorista — Esquema Estrella ([ES](04-retail-data-warehouse/README.md) | [EN](04-retail-data-warehouse/README.en.md))
- **Objetivo:** Modelar un Data Warehouse analítico (`dim_date`, `dim_product`, `dim_customer`, `dim_store`, `fact_sales`, `etl_watermarks`) con cálculo de márgenes, seudonimización `SHA-256` de correos y vistas BI (`vw_sales_bi`).
- **Arquitectura y justificación:** **Esquema Estrella (Kimball) con Carga Incremental por Watermark**. El modelado dimensional reduce la complejidad de consultas analíticas y acelera dashboards BI, mientras que el watermark asegura cargas incrementales eficientes e idempotentes.

### 05. Ingesta de Múltiples APIs REST ([ES](05-multi-api-ingestion/README.md) | [EN](05-multi-api-ingestion/README.en.md))
- **Objetivo:** Ingerir datos de 3 APIs externas con estructuras y paginaciones distintas hacia un modelo canónico único (`UnifiedRecord`), con modo offline reproducible, rate limiting, `Retry-After` y backoff exponencial.
- **Arquitectura y justificación:** **Fan-In / Adapter con Bulkhead y Gateway HTTP Resiliente**. Cada conector traduce su API al contrato canónico en aislamiento; el gateway centraliza protección anti-SSRF, límites de payload y reintentos sin duplicar lógica de red.

---

## Reproducibilidad con Docker y Podman

Todos los proyectos Junior incluyen un **`Containerfile` compatible con el estándar OCI** (usable sin cambios en **Docker** y **Podman**), ejecutándose con usuario **no-root (`appuser`, UID `10001`)**. Los proyectos con servicios auxiliares (`01`, `03`, `04`, `05`) incluyen además `docker-compose.yml` endurecido (publicado únicamente en `127.0.0.1` y con `no-new-privileges:true`).

### Comandos equivalentes (Docker vs Podman)

Desde la carpeta de cualquiera de los 5 proyectos (`01-retail-etl` a `05-multi-api-ingestion`):

```bash
# 1. Preparar variables de entorno locales (nunca commitear .env)
cp .env.example .env

# 2. Construir imagen OCI (compatible con Docker y Podman)
docker build -t <nombre-proyecto>:latest -f Containerfile .
# o con Podman:
podman build -t <nombre-proyecto>:latest -f Containerfile .

# 3. Levantar dependencias locales (PostgreSQL / Azurite en proyectos 01, 03, 04, 05)
docker compose up -d
# o con Podman:
podman compose up -d
```

### Ejemplos rápidos de ejecución en contenedor

| Proyecto | Comando con Docker | Comando con Podman |
| :--- | :--- | :--- |
| **01-retail-etl** | `docker run --rm --env-file .env retail-etl:latest --help` | `podman run --rm --env-file .env retail-etl:latest --help` |
| **02-gcp-data-lake** | `docker run --rm --env-file .env gcp-datalake:latest` | `podman run --rm --env-file .env gcp-datalake:latest` |
| **03-azure-data-factory** | `docker run --rm --env-file .env adf-pipeline:latest --validate-adf` | `podman run --rm --env-file .env adf-pipeline:latest --validate-adf` |
| **04-retail-data-warehouse** | `docker run --rm --env-file .env retail-dw:latest --show-kpis` | `podman run --rm --env-file .env retail-dw:latest --show-kpis` |
| **05-multi-api-ingestion** | `docker run --rm --env-file .env multi-api-ingest:latest --offline-demo --json-summary` | `podman run --rm --env-file .env multi-api-ingest:latest --offline-demo --json-summary` |

---

## Gobierno de datos y controles de seguridad verificados

Antes de publicar esta rama se verificaron en los 5 proyectos:

- **Calidad y gobierno de datos:** rechazo de encabezados CSV duplicados (exactos e insensibles a mayúsculas) previo a Pandas, validación estricta de esquemas y tipos, cuarentena trazable con motivo (`rejection_reason`), idempotencia verificada (`ON CONFLICT` / `MERGE`), auditoría de corridas y seudonimización `SHA-256` de PII (`04`).
- **Seguridad OWASP Top 10 / CWE:**
  - `A01 / CWE-22`: contención de rutas (`is_relative_to`) anti-Path Traversal y principio de mínimo privilegio en scripts GCP/Azure.
  - `A02 / CWE-798 / CWE-319`: cero secretos hardcodeados en código, YAML, SQL o JSON; TLS obligatorio (`sslmode`, `verify=True`, `encrypt="mandatory"`).
  - `A03 / CWE-89 / CWE-78 / CWE-1236`: SQL 100% parametrizado, validación `[ValidatePattern]` en scripts PowerShell y sanitización anti-CSV Formula Injection en cuarentena.
  - `A04 / CWE-400 / CWE-674`: límites de tamaño de archivo/respuesta HTTP y protección contra bombas de anidación JSON (`RecursionError`).
  - `A05 / CWE-250`: contenedores rootless (`USER appuser`) y servicios Compose restringidos a `127.0.0.1` con `no-new-privileges:true`.
  - `A10 / CWE-918`: allowlist HTTPS anti-SSRF con bloqueo de IPs privadas, loopback, metadata cloud y redirecciones (`05`).
- **Calidad de código y tests:** AST Python, JSON, YAML, TOML y PowerShell sin errores sintácticos; suite estricta `pytest -W error` aprobada en los 5 proyectos (**102 tests pasados, 0 fallidos, 0 advertencias**).

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
