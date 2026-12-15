# 02. Data Lake Básico en GCP

> **Idioma / Language:** **Español** | [English](README.en.md)

Data Lake reproducible en **Google Cloud Platform** que organiza archivos originales (CSV y JSON) en una zona `raw/`, los valida y convierte a **Parquet particionado** con **PyArrow** en una zona `processed/`, y los expone en **BigQuery** tanto como tabla externa (Hive-particionada) como tabla nativa particionada y clusterizada.

Incluye un modo `STORAGE_MODE=local` que replica la estructura del bucket en disco para desarrollar y probar el pipeline completo sin costos ni credenciales de GCP.

## Tipo de arquitectura

- **Patrón:** **Data Lake Multi-Zona (Raw / Processed) + Lake-to-Warehouse (ELT Serverless en GCP)**.
- **Por qué esta arquitectura:** desacopla el almacenamiento barato e inmutable en Object Storage (Cloud Storage `raw/` + `processed/` en Parquet particionado estilo Hive) del cómputo analítico serverless en BigQuery (tablas externas y nativas particionadas/clusterizadas), reduciendo costos de escaneo y manteniendo trazabilidad de archivos crudos.

## Arquitectura y flujo de datos

```mermaid
flowchart LR
    A["CSV / JSON en data/source/"] --> B["Ingesta (ingest_raw.py)"]
    B --> C["Cloud Storage: raw/orders/ingestion_date=YYYY-MM-DD/"]
    C --> D["Transformación PyArrow (transform_parquet.py)"]
    D -->|"Registros inválidos"| E["Cuarentena CSV (data/quarantine/)"]
    D -->|"Parquet Snappy particionado"| F["Cloud Storage: processed/orders/category=.../order_year=.../order_month=.../"]
    F --> G["BigQuery: Tabla externa (orders_external)"]
    F --> H["BigQuery: Tabla nativa particionada (orders_processed)"]
```

## Estructura del proyecto

```text
02-gcp-data-lake/
├── README.md / README.en.md
├── .env.example · Containerfile · pyproject.toml · requirements.txt
├── scripts/                 # setup_gcp.{ps1,sh}, cleanup_gcp.{ps1,sh}
├── sql/                     # 01_bigquery_tables.sql, 02_analytics_queries.sql
├── src/gcp_datalake/        # config, storage, ingest_raw, transform_parquet, load_bigquery, pipeline, logger
└── tests/                   # Tests de particionamiento Hive, PyArrow, GCS/BQ mock y OWASP
```

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Zonas inmutables `raw/` + `processed/`** | Sobrescribir CSVs originales | Preserva trazabilidad completa para auditorías y reprocesamientos sin re-extraer de los sistemas fuente. |
| **Parquet Snappy con particiones Hive externas** | CSV/JSON directo en BigQuery | Compresión columnar ~4–8× y *partition pruning* por `category`/`order_year`/`order_month`, reduciendo costos de escaneo en BigQuery. |
| **Tabla externa + Tabla nativa particionada/clusterizada** | Solo tabla externa | Permite consultas exploratorias inmediatas sobre GCS (`orders_external`) y máximo rendimiento BI en `orders_processed` (partición `DATE` + cluster `category, channel`). |
| **Dual Mode (`local` / `gcs`) + Rust opcional** | Dependencia obligatoria de GCP para desarrollar | Reproducción 100% local a costo \$0 + sanitización `CWE-1236` acelerada con `portfolio_fast_core` (con fallback Python). |

## Estructura del bucket y convenciones de nombres

```text
gs://<GCS_BUCKET_NAME>/
├── raw/
│   └── orders/
│       └── ingestion_date=2025-02-28/
│           ├── orders_2025_01.csv
│           └── orders_2025_02.json
└── processed/
    └── orders/
        ├── category=electronics/
        │   ├── order_year=2025/order_month=01/part-00000.parquet
        │   └── order_year=2025/order_month=02/part-00000.parquet
        ├── category=home/
        │   ├── order_year=2025/order_month=01/part-00000.parquet
        │   └── order_year=2025/order_month=02/part-00000.parquet
        └── category=sports/
            ├── order_year=2025/order_month=01/part-00000.parquet
            └── order_year=2025/order_month=02/part-00000.parquet
```

### Esquema Parquet (`PARQUET_SCHEMA`) y particiones Hive

Las columnas `category`, `order_year` y `order_month` se codifican únicamente en la ruta Hive (`category=.../order_year=.../order_month=.../`) y no se duplican dentro del archivo Parquet, cumpliendo con el requisito de Hive partitioning de BigQuery.

| Columna | Ubicación | Tipo PyArrow | Tipo BigQuery | Descripción |
| :--- | :--- | :--- | :--- | :--- |
| `order_id` | Parquet | `string` | `STRING` | Identificador único del pedido (deduplicado) |
| `order_date` | Parquet | `date32` | `DATE` | Fecha del pedido (clave de partición en BigQuery) |
| `customer_id` | Parquet | `string` | `STRING` | Identificador del cliente (mayúsculas) |
| `product_id` | Parquet | `string` | `STRING` | SKU del producto |
| `product_name` | Parquet | `string` | `STRING` | Nombre del producto |
| `channel` | Parquet | `string` | `STRING` | Canal de venta (`web`, `mobile`, `store`; cluster) |
| `quantity` | Parquet | `int64` | `INT64` | Unidades vendidas (`> 0`) |
| `unit_price` | Parquet | `float64` | `FLOAT64` | Precio unitario (`> 0`) |
| `total_amount` | Parquet | `float64` | `FLOAT64` | `round(quantity * unit_price, 2)` |
| `currency` | Parquet | `string` | `STRING` | Moneda ISO (`USD`) |
| `source_format` | Parquet | `string` | `STRING` | Formato de origen (`csv` o `json`) |
| `source_file` | Parquet | `string` | `STRING` | Nombre del archivo original en `raw/` |
| `processed_at` | Parquet | `timestamp[us, tz=UTC]` | `TIMESTAMP` | Timestamp UTC de procesamiento |
| `category` | Partición Hive | `string` (ruta) | `STRING` | Categoría normalizada en minúsculas (cluster) |
| `order_year` | Partición Hive | `int64` (ruta) | `INT64` | Año del pedido |
| `order_month` | Partición Hive | `int64` (ruta) | `INT64` | Mes del pedido |

## Controles de seguridad OWASP incluidos

- **A01 — Path Traversal y Mínimo Privilegio (`CWE-22`):** `validate_object_key()` + `is_relative_to()` impiden escapes de directorio; los valores de partición `category` se validan con `^[a-z0-9_-]{1,50}$`; `run_id` en cuarentena se restringe a `^[A-Za-z0-9_-]{1,64}$`; los scripts GCP aplican `--public-access-prevention`, `--uniform-bucket-level-access` y `GRANT roles/bigquery.dataEditor ON SCHEMA` acotado al dataset.
- **A03 — Inyección (`CWE-20`, `CWE-78`, `CWE-1236`):** validación regex estricta en identificadores GCP/BigQuery y parámetros `[ValidatePattern]` en scripts `.ps1`/`.sh`; sanitización anti-CSV Formula Injection (espacios/saltos Unicode y `-inf`) en cuarentena.
- **A04 / A05 — Anti-DoS y Contenedores (`CWE-400`, `CWE-250`):** límite `MAX_INPUT_FILE_MB` tanto en ingesta como en transformación Parquet; `Containerfile` no-root (`USER appuser`, UID `10001`).

## Instalación

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

## Ejecución en modo local (sin costo ni cuenta GCP)

Por defecto `.env.example` usa `STORAGE_MODE=local`:

```powershell
gcp-datalake
```

Esto ingesta `data/source/orders_2025_01.csv` y `data/source/orders_2025_02.json` en `data/lake/raw/`, genera los archivos Parquet particionados en `data/lake/processed/` y exporta las filas inválidas a `data/quarantine/`.

## Despliegue y carga en la nube (Google Cloud Platform: GCS + BigQuery)

1. **Aprovisionar recursos en GCP** (bucket Cloud Storage con prevención de acceso público, dataset de BigQuery y Service Account de privilegios mínimos):

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp.ps1 -ProjectId "tu-proyecto-gcp" -BucketName "tu-bucket-unico-datalake"
   ```

   *(En Linux/macOS: `./scripts/setup_gcp.sh tu-proyecto-gcp tu-bucket-unico-datalake`)*

2. **Autenticarse con Application Default Credentials (ADC)** (evitando exportar archivos JSON de Service Account):

   ```powershell
   gcloud auth application-default login
   gcloud config set project "tu-proyecto-gcp"
   ```

3. **Configurar `.env` para el entorno cloud:**

   ```env
   STORAGE_MODE=gcs
   GCP_PROJECT_ID=tu-proyecto-gcp
   GCP_LOCATION=US
   GCS_BUCKET_NAME=tu-bucket-unico-datalake
   BQ_DATASET=retail_datalake
   ```

4. **Cargar archivos fuente, convertir a Parquet particionado y cargar en BigQuery:**

   El comando `gcp-datalake` sube automáticamente `data/source/*.{csv,json}` a `gs://<GCS_BUCKET_NAME>/raw/orders/ingestion_date=YYYY-MM-DD/`, genera los Parquet Snappy particionados por Hive en `processed/orders/` y actualiza tanto la tabla externa (`orders_external`) como la tabla nativa particionada (`orders_processed`) en BigQuery:

   ```powershell
   gcp-datalake --storage-mode gcs --ingestion-date 2025-02-28
   ```

   *(Opcional: si preferís subir archivos manualmente a la zona `raw/` antes de procesar, podés usar `gcloud storage cp data/source/* gs://tu-bucket-unico-datalake/raw/orders/ingestion_date=2025-02-28/`.)*

5. **Verificar archivos en Cloud Storage y consultar en BigQuery:**

   ```powershell
   # Inspeccionar particiones Hive generadas en GCS
   gcloud storage ls -r "gs://tu-bucket-unico-datalake/processed/orders/"

   # Ejecutar consultas analíticas en BigQuery (reemplazando el placeholder de proyecto)
   (Get-Content sql/02_analytics_queries.sql -Raw).Replace('${GCP_PROJECT_ID}', 'tu-proyecto-gcp') | bq query --use_legacy_sql=false --project_id="tu-proyecto-gcp" --location="US"
   ```

   *(Si necesitás recrear los DDL manualmente desde BigQuery Console, reemplazá `<PROJECT_ID>` y `<GCS_BUCKET_NAME>` en `sql/01_bigquery_tables.sql`.)*

## Ejecución en contenedor (Podman o Docker)

```powershell
# Con Podman
podman build -t gcp-datalake:latest -f Containerfile .
podman run --rm --env-file .env -v "${PWD}/data:/app/data" gcp-datalake:latest

# Con Docker
docker build -t gcp-datalake:latest -f Containerfile .
docker run --rm --env-file .env -v "${PWD}/data:/app/data" gcp-datalake:latest
```

## Pruebas

```powershell
pytest -v
```

## Costos estimados y limpieza de recursos

- **Cloud Storage (Standard, US):** ~\$0.020 por GB/mes. Con datasets de portafolio (< 100 MB), el costo mensual es prácticamente **\$0** (dentro de la cuota gratuita de 5 GB/mes de Always Free en regiones elegibles).
- **BigQuery:** la capa gratuita incluye **10 GB de almacenamiento/mes** y **1 TB de consultas/mes** sin costo.
- **Limpieza:** para eliminar el dataset, el bucket y la Service Account al terminar las pruebas:

  ```powershell
  .\scripts\cleanup_gcp.ps1 -ProjectId "tu-proyecto-gcp" -BucketName "tu-bucket-unico-datalake"
  ```

## Limitaciones conocidas y mejoras futuras

- **Procesamiento en memoria:** `transform_raw_to_parquet` consolida los archivos en memoria; para volúmenes grandes conviene migrar a **Dataproc Serverless (PySpark)** o **Dataflow**.
- **Cargas incrementales:** actualmente reescribe `processed/orders/` y usa `WRITE_TRUNCATE` en BigQuery; en producción se recomienda procesar por partición de fecha (`ingestion_date`) con `MERGE`.
- **Ciclo de vida:** agregar reglas de Lifecycle en Cloud Storage para mover `raw/` a `Nearline`/`Coldline` tras 30-90 días.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
