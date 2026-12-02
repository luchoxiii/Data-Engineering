# 01. Pipeline ETL de Ventas Minoristas

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline ETL modular e idempotente que ingiere uno o varios archivos CSV de ventas minoristas, aplica reglas de calidad de datos, separa registros inválidos en cuarentena y carga los datos limpios en **PostgreSQL** con auditoría de ejecuciones.

## Arquitectura y flujo de datos

```mermaid
flowchart LR
    A["CSV(s) en data/raw/"] --> B["Extract (extract.py)"]
    B --> C["Transform & Quality (transform.py)"]
    C -->|"Registros válidos + deduplicados"| D["Load UPSERT (load.py)"]
    C -->|"Registros inválidos + motivo"| E["Quarantine CSV (data/quarantine/)"]
    D --> F[("PostgreSQL: retail.sales")]
    D --> G[("PostgreSQL: retail.etl_runs")]
    F --> H["Consultas analíticas (sql/02_analytics_queries.sql)"]
```

## Estructura del proyecto

```text
01-retail-etl/
├── README.md
├── .env.example
├── .gitignore
├── pyproject.toml
├── requirements.txt
├── docker-compose.yml
├── Containerfile
├── data/
│   ├── raw/
│   │   ├── sales_2025_01.csv
│   │   └── sales_2025_02.csv
│   └── quarantine/
├── sql/
│   ├── 01_schema.sql
│   └── 02_analytics_queries.sql
├── src/
│   └── retail_etl/
│       ├── config.py
│       ├── logger.py
│       ├── extract.py
│       ├── transform.py
│       ├── load.py
│       └── pipeline.py
└── tests/
    ├── conftest.py
    ├── test_extract.py
    ├── test_transform.py
    ├── test_load.py
    └── test_integration.py
```

## Reglas de calidad y transformación

- **Normalización de encabezados:** convierte nombres de columnas con espacios o mayúsculas (`Transaction ID`, `Sale Date`) a `snake_case`.
- **Validación estructural:** exige la presencia de las 11 columnas obligatorias antes de transformar.
- **Limpieza y normalización de valores:**
  - Elimina espacios sobrantes y trata strings vacíos / `NULL` como nulos.
  - Convierte IDs (`transaction_id`, `store_id`, `customer_id`, `product_id`) a mayúsculas.
  - Normaliza `category` a Title Case y `payment_method` a minúsculas.
  - Completa `discount_pct` faltante con `0.00`.
  - Calcula `total_amount = round(quantity * unit_price * (1 - discount_pct / 100), 2)`.
- **Cuarentena:** cualquier fila con campos obligatorios faltantes, fecha inválida, `quantity <= 0` (o no entero), `unit_price <= 0` o `discount_pct` fuera de `[0, 100]` se exporta a `data/quarantine/quarantine_<run_id>.csv` con la columna `rejection_reason`.
- **Idempotencia:**
  - Deduplicación por `transaction_id` dentro del lote (conservando la última aparición).
  - Carga mediante `INSERT ... ON CONFLICT (transaction_id) DO UPDATE`, permitiendo re-ejecutar el pipeline sin duplicar filas.

## Requisitos previos

- Python 3.10+
- **Docker** (Docker Compose) **o Podman** (Podman Compose / `podman run`) para PostgreSQL local

## Instalación y configuración

1. Crear y activar un entorno virtual:

   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   pip install -e .
   ```

2. Copiar las variables de entorno de ejemplo:

   ```powershell
   Copy-Item .env.example .env
   ```

3. Levantar PostgreSQL con **Docker** o **Podman**:

   **Opción A — Docker Compose:**

   ```powershell
   docker compose up -d
   ```

   **Opción B — Podman Compose:**

   ```powershell
   podman compose up -d
   ```

   **Opción C — Podman directo (sin compose):**

   ```powershell
   podman volume create retail_etl_pgdata
   podman run -d `
     --name retail_etl_postgres `
     -e POSTGRES_DB=retail_db `
     -e POSTGRES_USER=retail_user `
     -e POSTGRES_PASSWORD=change_me_local_only `
     -p 5432:5432 `
     -v retail_etl_pgdata:/var/lib/postgresql/data `
     -v "${PWD}/sql/01_schema.sql:/docker-entrypoint-initdb.d/01_schema.sql:ro" `
     docker.io/library/postgres:16-alpine
   ```

   > En Linux con SELinux habilitado, agregar `:ro,Z` al volumen del archivo SQL.

   En todos los casos el contenedor ejecuta automáticamente `sql/01_schema.sql` al inicializarse y expone PostgreSQL en `localhost:5432`.

### Opcional: ejecutar el ETL en contenedor (`Containerfile`)

```powershell
# Con Podman (Linux: --network host; Windows/macOS Podman Machine: host.containers.internal)
podman build -t retail-etl:latest -f Containerfile .
podman run --rm --env-file .env -e POSTGRES_HOST=host.containers.internal retail-etl:latest

# Con Docker
docker build -t retail-etl:latest -f Containerfile .
docker run --rm --env-file .env --add-host=host.docker.internal:host-gateway -e POSTGRES_HOST=host.docker.internal retail-etl:latest
```

## Ejecución del pipeline

### Modo completo (carga en PostgreSQL)

```powershell
python -m retail_etl.pipeline
```

O usando el comando instalado por `pyproject.toml`:

```powershell
retail-etl
```

### Modo validación sin base de datos (`--dry-run`)

```powershell
python -m retail_etl.pipeline --dry-run
```

### Procesar un archivo específico

```powershell
python -m retail_etl.pipeline --input data/raw/sales_2025_01.csv
```

## Consultas analíticas de ejemplo

Con PostgreSQL levantado, podés ejecutar las consultas de `sql/02_analytics_queries.sql`:

```powershell
# Con Docker
Get-Content sql/02_analytics_queries.sql | docker exec -i retail_etl_postgres psql -U retail_user -d retail_db

# Con Podman
Get-Content sql/02_analytics_queries.sql | podman exec -i retail_etl_postgres psql -U retail_user -d retail_db
```

## Pruebas

Ejecutar pruebas unitarias y de integración (`dry-run` + PostgreSQL si está activo):

```powershell
pytest -v
```

Para correr solo pruebas unitarias sin depender de Docker:

```powershell
pytest -v -m "not integration"
```

## Limitaciones conocidas y mejoras futuras

- **Escalabilidad en memoria:** `pandas.read_csv` carga los archivos en memoria; para archivos de varios GB conviene leer en chunks (`chunksize`) o migrar a PySpark/Polars.
- **Carga masiva:** `executemany` con `UPSERT` es suficiente para decenas de miles de filas; para volúmenes altos se recomienda `COPY` hacia una tabla `staging` temporal seguido de `INSERT ... ON CONFLICT`.
- **Formatos de fecha:** actualmente se exige ISO-8601 (`YYYY-MM-DD`); si llegan fuentes heterogéneas se puede parametrizar el formato por origen.
- **Orquestación:** en el proyecto `10-dataops-orchestration` este tipo de pipeline se integra con Apache Airflow y CI/CD.
