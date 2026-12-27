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

## Integración y Aceleración con Rust

Este proyecto integra de forma nativa el crate compartido **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)), compilado en Rust puro (`cdylib` sin dependencias externas, expuesto vía `ctypes`) para acelerar la sanitización OWASP `CWE-1236` en cuarentena.

| Módulo consumidor | Funciones Rust (`portfolio_fast_core`) | Uso en el pipeline | Fallback automático |
| :--- | :--- | :--- | :--- |
| `src/retail_etl/transform.py` | `sanitize_csv_value_rs`, `sanitize_csv_batch` | `sanitize_csv_value()` (celda individual) y `save_quarantine()` (sanitización en lote por columna contra CSV Formula Injection preservando números negativos puros) | Python puro sin dependencias externas (`FORMULA_PREFIXES` + `SAFE_NEGATIVE_NUM_RE`) cuando el binario nativo no está instalado |

### Compilación e instalación opcional del acelerador nativo

Si el paquete `portfolio_fast_core` no está instalado, el pipeline opera automáticamente con el fallback en Python puro con paridad funcional garantizada. Para habilitar la aceleración nativa en Rust:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 01-retail-etl)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca nativa (Windows .dll; en Linux .so / macOS .dylib según rust_core/README.md)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar el wrapper en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y ejecución de `cargo test`.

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

## Despliegue y carga en la nube (Guía Multi-Cloud: AWS, Azure y GCP)

Este pipeline tiene **soporte nativo para PostgreSQL administrado** (`psycopg` con `POSTGRES_SSLMODE`, `POSTGRES_SSLROOTCERT` y detección automática de sockets Unix `/cloudsql/...` en `src/retail_etl/config.py`), por lo que el mismo paquete (`retail-etl`) y contenedor endurecido (`Containerfile`) operan de forma nativa sobre **AWS RDS for PostgreSQL**, **Azure Database for PostgreSQL** y **GCP Cloud SQL for PostgreSQL**.

> **Soporte en el repositorio:**
> - **Nativo (PostgreSQL + `Containerfile`):** AWS RDS, Azure Database for PostgreSQL y GCP Cloud SQL (incluyendo detección automática de Cloud SQL Auth Proxy `/cloudsql/...`).
> - **Integración portable de almacenamiento/orquestación:** sincronización previa de lotes CSV desde S3 / ADLS Gen2 / Cloud Storage hacia `data/raw/` antes de invocar `retail-etl`.

### Matriz de equivalencias Multi-Cloud

| Capa del pipeline | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Almacenamiento CSV / Cuarentena** | Amazon S3 (`s3://<BUCKET>/raw/` y `quarantine/`) | ADLS Gen2 (`datalake/raw/` y `quarantine/`) | Cloud Storage (`gs://<BUCKET>/raw/` y `quarantine/`) |
| **Cómputo y Orquestación** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Base de datos destino** | Amazon RDS for PostgreSQL (nativo) | Azure Database for PostgreSQL Flexible Server (nativo) | Cloud SQL for PostgreSQL (nativo + Auth Proxy) |
| **Secretos e Identidad (IAM)** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observabilidad y Auditoría** | CloudWatch Logs + tabla `retail.etl_runs` | Azure Monitor / Log Analytics + `retail.etl_runs` | Cloud Logging + tabla `retail.etl_runs` |

### Variables base con TLS obligatorio (común a las 3 nubes)

```env
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=retail_db
POSTGRES_USER=retail_etl_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
# Opcional cuando el proveedor requiere CA raíz personalizada:
# POSTGRES_SSLROOTCERT=/ruta/a/ca-bundle.pem
POSTGRES_CONNECT_TIMEOUT=15
RAW_DATA_DIR=data/raw
QUARANTINE_DIR=data/quarantine
```

*(Usar `POSTGRES_SSLMODE=require` si el entorno no monta el certificado CA raíz, o `POSTGRES_SSLROOTCERT` para `verify-ca`/`verify-full`.)*

---

### Integración en AWS

1. **Autenticación IAM / OIDC y secreto de base de datos** (evitando credenciales estáticas en código):

   ```bash
   aws sts get-caller-identity

   # Guardar la contraseña de RDS en AWS Secrets Manager
   aws secretsmanager create-secret \
     --name "retail-etl/postgres-password" \
     --secret-string "<STRONG_DB_PASSWORD>" \
     --region <REGION>
   ```

2. **Publicar la imagen del `Containerfile` en Amazon ECR y sincronizar CSVs en S3:**

   ```bash
   aws ecr get-login-password --region <REGION> | docker login --username AWS --password-stdin <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com
   docker build -t <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-etl:latest -f Containerfile .
   docker push <ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/retail-etl:latest

   # Respaldar lotes de entrada en S3 (opcional para staging)
   aws s3 sync data/raw/ "s3://<BUCKET>/retail-etl/raw/" --sse AES256
   ```

3. **Inicializar esquema y ejecutar carga en Amazon RDS for PostgreSQL:**

   ```bash
   # Descargar CA global de RDS para verify-full y aplicar sql/01_schema.sql
   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id retail-etl/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_schema.sql
   retail-etl
   ```

4. **Ejecución serverless programada (ECS Fargate + EventBridge):**

   ```bash
   # Ejecutar tarea one-shot en ECS Fargate usando IAM Execution Role con lectura a Secrets Manager
   aws ecs run-task \
     --cluster <ECS_CLUSTER> \
     --launch-type FARGATE \
     --task-definition retail-etl-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region <REGION>
   ```

   Verificar KPIs y auditoría con `psql ... -f sql/02_analytics_queries.sql` y subir cuarentena (`data/quarantine/`) a `s3://<BUCKET>/retail-etl/quarantine/`.

---

### Integración en Microsoft Azure

1. **Autenticación con Entra ID (`az login`), Key Vault y registro de contenedores (ACR):**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   # Guardar secreto en Azure Key Vault (autenticado con RBAC / Managed Identity)
   az keyvault secret set \
     --vault-name "<KEY_VAULT>" \
     --name "retail-etl-pg-password" \
     --value "<STRONG_DB_PASSWORD>"

   # Construir y publicar el Containerfile en ACR
   az acr build --registry "<ACR_NAME>" --image retail-etl:latest --file Containerfile .
   ```

2. **Subir lotes CSV a ADLS Gen2 (opcional) e inicializar Azure Database for PostgreSQL:**

   ```bash
   az storage fs directory upload \
     --account-name "<STORAGE_ACCOUNT>" \
     --file-system datalake \
     --source "data/raw" \
     --destination-path "retail-etl/raw" \
     --auth-mode login

   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name retail-etl-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql
   retail-etl --input data/raw/sales_2025_02.csv
   ```

3. **Desplegar como Azure Container Apps Job programado (con Managed Identity + Key Vault):**

   ```bash
   az containerapp job create \
     --name retail-etl-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 3 * * *" \
     --image "<ACR_NAME>.azurecr.io/retail-etl:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/retail-etl-pg-password,identityref:system" \
     --env-vars "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_DB=retail_db" "POSTGRES_USER=retail_etl_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass"

   az containerapp job start --name retail-etl-job --resource-group "<RESOURCE_GROUP>"
   ```

   Verificar la corrida con `psql ... -f sql/02_analytics_queries.sql`.

---

### Integración en Google Cloud Platform (GCP)

1. **Autenticación con ADC / Service Account, Artifact Registry y Secret Manager:**

   ```bash
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   printf '%s' "<STRONG_DB_PASSWORD>" | gcloud secrets create retail-etl-pg-password --data-file=-

   # Subir imagen del Containerfile a Artifact Registry
   gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-etl:latest" .
   ```

2. **Ejecución nativa en GCP (Cloud Run Job + Cloud SQL for PostgreSQL):**

   Cuando se monta Cloud SQL mediante Auth Proxy (`--set-cloudsql-instances`), el socket Unix queda en `/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>` (túnel mTLS gestionado por GCP). `DatabaseConfig` (`src/retail_etl/config.py`) detecta automáticamente `POSTGRES_HOST=/cloudsql/...` y evita el fallo de `sslmode=require` sobre sockets Unix:

   ```bash
   gcloud run jobs deploy retail-etl-job \
     --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/retail-etl:latest" \
     --region="<REGION>" \
     --service-account="sa-retail-etl@<PROJECT_ID>.iam.gserviceaccount.com" \
     --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
     --set-env-vars="POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_DB=retail_db,POSTGRES_USER=retail_etl_user" \
     --set-secrets="POSTGRES_PASSWORD=retail-etl-pg-password:latest"

   gcloud run jobs execute retail-etl-job --region="<REGION>"
   ```

   *(Opcional: si conectás por IP pública/privada sin Auth Proxy, usá `POSTGRES_SSLMODE=verify-ca` + `POSTGRES_SSLROOTCERT=/ruta/a/server-ca.pem` y almacená los CSVs crudos en `gs://<BUCKET>/retail-etl/raw/` con `gcloud storage cp data/raw/*.csv gs://<BUCKET>/retail-etl/raw/`.)*

3. **Inicialización manual del esquema y verificación analítica (CLI / contenedor local hacia cualquier nube):**

   ```powershell
   # Opcional: retail-etl también aplica sql/01_schema.sql de forma idempotente
   psql "host=$env:POSTGRES_HOST port=5432 dbname=retail_db user=retail_etl_user sslmode=require" -f sql/01_schema.sql

   # Ejecutar todos los CSV en data/raw/ o un archivo puntual con UPSERT idempotente
   retail-etl
   retail-etl --input data/raw/sales_2025_02.csv

   # Contenedor endurecido no-root (Containerfile)
   podman build -t retail-etl:latest -f Containerfile .
   podman run --rm --env-file .env -v "${PWD}/data:/app/data" retail-etl:latest

   # Verificar auditoría (retail.etl_runs) y métricas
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
