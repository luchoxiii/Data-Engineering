# 01. Pipeline ETL de Ventas Minoristas

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline ETL modular e idempotente que ingiere uno o varios archivos CSV de ventas minoristas, aplica reglas de calidad de datos, separa registros inválidos en cuarentena y carga los datos limpios en **PostgreSQL** con auditoría de ejecuciones.

## Tipo de arquitectura

- **Patrón:** **Batch ETL Clásico (Extract → Transform → Load)** modular por capas con **Dead-Letter / Cuarentena** y carga idempotente (**UPSERT**).
- **Por qué esta arquitectura:** ideal para archivos CSV pequeños a medianos con reglas de calidad estrictas antes de escribir en una base relacional OLTP/analítica, garantizando reproducibilidad sin duplicados y trazabilidad de ejecuciones (`retail.etl_runs`).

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

## Decisiones arquitectónicas (ADR y Trade-offs)

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **ETL por capas (`extract` → `transform` → `load`)** | Script monolítico único | Permite probar extracción, reglas de calidad y carga de forma aislada (`--dry-run` sin BD) y reutilizar el validador en CI/CD. |
| **Cuarentena trazable (`quarantine_<run_id>.csv`)** | Abortar el lote ante 1 fila corrupta o ignorarla | Evita detener la operación por un registro defectuoso y conserva evidencia auditable con motivo (`rejection_reason`) y sanitización `CWE-1236`. |
| **UPSERT por `transaction_id` + tabla `retail.etl_runs`** | `INSERT` puro o `TRUNCATE + LOAD` | Garantiza idempotencia ante reintentos o archivos reenviados sin perder histórico ni duplicar ventas. |
| **Aceleración Rust opcional (`portfolio_fast_core`)** | Sanitización CSV solo en Python | Acelera sanitización masiva `CWE-1236` en Rust nativo manteniendo fallback transparente a Python puro. |

## Controles de seguridad OWASP y aceleración Rust

- **A02 — Secretos y TLS (`CWE-798`, `CWE-319`):** cero contraseñas hardcodeadas, `field(repr=False)`, `psycopg.conninfo.make_conninfo(...)`, `POSTGRES_SSLMODE` (`verify-full`/`require`) y detección automática de sockets Unix `/cloudsql/...` en GCP Cloud Run.
- **A03 — Inyección (`CWE-89`, `CWE-1236`):** SQL 100% parametrizado y sanitización anti-CSV Formula Injection (acelerada opcionalmente con `portfolio_fast_core` en Rust).
- **A04 / A05 — DoS y Contenedores (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB`, validación de longitudes `VARCHAR`, `Containerfile` no-root (`USER appuser`, UID `10001`) y PostgreSQL en `127.0.0.1` con `no-new-privileges:true`.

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

   **Opción C — Podman directo (sin compose, endurecido OWASP A05):**

   ```powershell
   podman volume create retail_etl_pgdata
   podman run -d `
     --name retail_etl_postgres `
     --security-opt=no-new-privileges `
     --env-file .env `
     -p 127.0.0.1:5432:5432 `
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

> **Nota de puerto local:** si ya tenés un servicio PostgreSQL nativo ocupando `localhost:5432`, cambiá `POSTGRES_PORT=5433` en `.env` al usar `docker compose` / `podman compose`.

## Despliegue y carga en la nube (PostgreSQL administrado)

Este pipeline es agnóstico de proveedor y puede cargar directamente en **AWS RDS for PostgreSQL**, **GCP Cloud SQL for PostgreSQL** o **Azure Database for PostgreSQL**:

1. **Configurar variables de entorno con TLS obligatorio en `.env` (o Secret Manager / Key Vault):**

   ```env
   POSTGRES_HOST=tu-instancia.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=retail_db
   POSTGRES_USER=retail_etl_user
   POSTGRES_PASSWORD=<secreto-gestionado>
   POSTGRES_SSLMODE=verify-full
   POSTGRES_CONNECT_TIMEOUT=15
   ```

   *(Usar `POSTGRES_SSLMODE=require` si el proveedor no requiere certificado CA customizado en el cliente, o definir `POSTGRES_SSLROOTCERT=/ruta/a/server-ca.pem` para `verify-ca`/`verify-full` en GCP Cloud SQL.)*

   **Ejecución nativa en GCP (Cloud Run Job + Cloud SQL for PostgreSQL):**
   Cuando se monta Cloud SQL mediante Auth Proxy (`--set-cloudsql-instances`), el socket Unix queda en `/cloudsql/<PROJECT>:<REGION>:<INSTANCE>` (túnel mTLS gestionado por GCP). `DatabaseConfig` detecta automáticamente `POSTGRES_HOST=/cloudsql/...` y evita el fallo de `sslmode=require` sobre sockets Unix:

   ```bash
   gcloud run jobs deploy retail-etl-job \
     --image=<REGION>-docker.pkg.dev/<PROJECT>/data-eng/retail-etl:latest \
     --region=<REGION> \
     --set-cloudsql-instances=<PROJECT>:<REGION>:<INSTANCE> \
     --set-env-vars="POSTGRES_HOST=/cloudsql/<PROJECT>:<REGION>:<INSTANCE>,POSTGRES_DB=retail_db,POSTGRES_USER=retail_etl_user" \
     --set-secrets="POSTGRES_PASSWORD=retail-etl-pg-password:latest"
   gcloud run jobs execute retail-etl-job --region=<REGION>
   ```

2. **Inicializar el esquema y las tablas en la base cloud** (opcional, `retail-etl` también ejecuta `sql/01_schema.sql` de forma idempotente):

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql
   ```

3. **Cargar los archivos CSV en la nube** (desde CLI local, VM, Cloud Run Job, AWS ECS Task o Azure Container Apps):

   ```powershell
   # Cargar todos los CSV presentes en data/raw/
   retail-etl

   # O cargar un archivo específico con UPSERT idempotente
   retail-etl --input data/raw/sales_2025_02.csv
   ```

   Con contenedor endurecido (`Containerfile`):

   ```powershell
   podman build -t retail-etl:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-etl:latest
   ```

4. **Verificar auditoría de carga y métricas analíticas:**

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/02_analytics_queries.sql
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

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
