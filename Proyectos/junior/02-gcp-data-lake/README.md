# 02. Data Lake Básico en GCP

> **Idioma / Language:** **Español** | [English](README.en.md)

Data Lake reproducible en **Google Cloud Platform** que organiza archivos originales (CSV y JSON) en una zona `raw/`, los valida y convierte a **Parquet particionado** con **PyArrow** en una zona `processed/`, y los expone en **BigQuery** tanto como tabla externa (Hive-particionada) como tabla nativa particionada y clusterizada.

Incluye un modo `STORAGE_MODE=local` que replica la estructura del bucket en disco para desarrollar y probar el pipeline completo sin costos ni credenciales de GCP.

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

## Ejecución en Google Cloud Platform (GCS + BigQuery)

1. Aprovisionar el bucket, dataset y Service Account de privilegios mínimos:

   ```powershell
   .\scripts\setup_gcp.ps1 -ProjectId "tu-proyecto-gcp" -BucketName "tu-bucket-unico-datalake"
   ```

   *(En Linux/macOS: `./scripts/setup_gcp.sh tu-proyecto-gcp tu-bucket-unico-datalake`)*

2. Autenticarse localmente con Application Default Credentials (recomendado en lugar de exportar claves JSON):

   ```powershell
   gcloud auth application-default login
   ```

3. Actualizar `.env` con `STORAGE_MODE=gcs`, `GCP_PROJECT_ID` y `GCS_BUCKET_NAME`.

4. Ejecutar el pipeline completo:

   ```powershell
   gcp-datalake --storage-mode gcs
   ```

5. Ejecutar consultas analíticas en BigQuery usando `sql/02_analytics_queries.sql`.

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
