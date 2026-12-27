# 05. Ingesta de Múltiples APIs REST

> **Idioma / Language:** **Español** | [English](README.en.md)

Sistema modular y resiliente que consume **tres endpoints REST heterogéneos**, normaliza sus respuestas JSON hacia un contrato de datos común (`UnifiedRecord`), aísla fallos por fuente para que el error de una API no bloquee al resto, y persiste los datos de forma idempotente en **SQLite (local)**, **PostgreSQL (Podman/Docker)** y opcionalmente **BigQuery**, cumpliendo controles **OWASP (incluyendo anti-SSRF A10)**.

## Tipo de arquitectura

- **Patrón:** **Hub de Ingesta Multi-Fuente Desacoplado (Fan-In / Adapter Pattern)** con **Aislamiento de Fallos (Bulkhead)**, **Contrato Canónico (`UnifiedRecord`)** y **Gateway HTTP Resiliente** (anti-SSRF, rate limiting, `Retry-After` y backoff exponencial).
- **Por qué esta arquitectura:** permite integrar APIs REST con esquemas y paginaciones heterogéneas sin acoplamiento entre conectores, garantizando que la caída de una API externa no bloquee la ingesta ni la persistencia de las demás fuentes.

## Arquitectura y flujo de datos

```mermaid
flowchart LR
    A["API A: Open-Meteo (Clima)"] --> D["ResilientHTTPClient (HTTPS + Allowlist anti-SSRF + Rate Limit + Retry-After)"]
    B["API B: Frankfurter (Tipos de cambio FX)"] --> D
    C["API C: DummyJSON (Catálogo paginado)"] --> D
    D --> E["Normalización a contrato común (UnifiedRecord)"]
    E --> F[("SQLite local / PostgreSQL: api_hub.unified_metrics")]
    E --> G[("Auditoría por fuente: api_hub.ingestion_runs")]
    E -.->|"ENABLE_BIGQUERY=true"| H[("BigQuery: unified_api_metrics")]
```

## Estructura del proyecto

```text
05-multi-api-ingestion/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── sql/                     # 01_schema_postgres.sql
├── src/multi_api_ingestion/
│   ├── config.py · logger.py · models.py · http_client.py
│   ├── connectors/          # weather_api.py, fx_rates_api.py, catalog_api.py
│   └── storage.py · pipeline.py
└── tests/                   # Resiliencia HTTP, aislamiento Bulkhead, SSRF A10 y almacenamiento
```

## Contrato canónico (`UnifiedRecord`) y Decisiones arquitectónicas (ADR)

Todos los conectores heterogéneos mapean sus payloads JSON a un esquema común (`source_api`, `entity_key`, `metric_name`, `metric_value`, `unit`, `observed_at_utc`, `ingested_at_utc`, `payload_json`), desacoplando almacenamiento y analítica de los cambios de cada proveedor.

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Patrón Adapter + Contrato Canónico (`UnifiedRecord`)** | Tabla distinta por cada API | Permite sumar nuevas APIs creando un único conector sin alterar `storage.py`, `pipeline.py` ni el esquema SQL/BigQuery. |
| **Aislamiento de fallos (*Bulkhead*) por fuente** | Abortar todo el job si cae 1 API | La caída o *rate limit* de un proveedor externo se audita en `api_hub.ingestion_runs` sin bloquear las fuentes sanas (salvo con `--strict`). |
| **Gateway HTTP resiliente con Allowlist SSRF *fail-closed*** | Llamadas `requests.get()` directas por conector | Centraliza HTTPS obligatorio, bloqueo de IPs privadas/IMDS (`169.254.169.254`, `metadata.google.internal`), `Retry-After` y tope de bytes/páginas. |
| **Persistencia idempotente multi-destino** | Inserción ciega sin clave natural | Clave natural `(source_api, entity_key, metric_name, observed_at_utc)` evita duplicados en SQLite/PostgreSQL y audita cada corrida. |

## APIs integradas, límites y condiciones de uso

| Fuente (`source_api`) | Endpoint | Autenticación | Paginación / Límites |
| :--- | :--- | :--- | :--- |
| `open_meteo_weather` | `https://api.open-meteo.com/v1/forecast` | Sin clave (uso no comercial; soporta `WEATHER_API_KEY` para plan comercial) | Request único; respetar rate limit (`HTTP_MIN_INTERVAL_SECONDS`) |
| `frankfurter_fx` | `https://api.frankfurter.dev/v1/latest` | Sin clave (datos BCE; soporta `FX_API_KEY`) | Request único; actualización diaria hábil |
| `dummyjson_catalog` | `https://dummyjson.com/products` | Sin clave (API pública de pruebas; soporta `CATALOG_API_KEY`) | Paginación `limit`/`skip` acotada por `HTTP_MAX_PAGES` |

## Controles de seguridad OWASP implementados

- **A10 — SSRF (`CWE-918`):** `validate_endpoint_url()` exige `HTTPS`, valida contra `ALLOWED_API_HOSTS`, bloquea IPs privadas/loopback/metadata (`169.254.169.254`, `10.x`, `127.x`, `localhost`, `metadata.google.internal`), prohíbe credenciales embebidas en URL y deshabilita redirecciones (`follow_redirects=False`).
- **A02 — Secrets & TLS (`CWE-798`, `CWE-532`, `CWE-319`):** sin contraseñas hardcodeadas; `field(repr=False)` en passwords y API keys; `redact_headers()` para `Authorization` / `X-API-Key`; TLS verificado (`verify=True`) y `sslmode` en PostgreSQL.
- **A03 — SQL Injection (`CWE-89`):** consultas 100% parametrizadas.
- **A04 — DoS (`CWE-400`):** timeout por solicitud, tope `HTTP_MAX_RESPONSE_BYTES`, tope `HTTP_MAX_PAGES` y backoff exponencial con `Retry-After` acotado (máx. 30s).
- **A05 — Contenedores (`CWE-250`):** `Containerfile` no-root (`appuser`, UID `10001`) y `docker-compose.yml` en `127.0.0.1` con `no-new-privileges:true`.

## Integración y Aceleración con Rust

- **Estado actual:** este hub es una carga de trabajo **HTTP/REST limitada por I/O de red** implementada en **Python puro** (`src/multi_api/http_client.py` sobre `httpx` + `json` de la biblioteca estándar, regulada por `HTTP_MIN_INTERVAL_SECONDS` por API) y **no importa actualmente `portfolio_fast_core`**.
- **Integración opcional del ecosistema Rust:**
  - **`orjson` (Rust):** para ingesta de alto volumen con respuestas JSON masivas, el parseo y la serialización de `payload_json` pueden acelerarse sustituyendo `json` por `orjson` con fallback transparente al módulo estándar.
  - **`portfolio_fast_core`** ([rust_core/README.md](../../../rust_core/README.md)): si extiendes el hub con exportaciones CSV masivas en cuarentena o pseudonimización de PII por lotes, puedes compilar e instalar el crate compartido (`sanitize_csv_batch` / `hash_pii_batch`) manteniendo un fallback automático y sin dependencias en Python puro:

```powershell
# 1. Compilar el crate compartido en modo release (desde la raíz de 05-multi-api-ingestion)
cargo build --release --manifest-path ../../../rust_core/Cargo.toml

# 2. Copiar la biblioteca compilada (Windows .dll; ver rust_core/README.md para Linux .so / macOS .dylib)
Copy-Item ../../../rust_core/target/release/portfolio_fast_core.dll ../../../rust_core/python/portfolio_fast_core/portfolio_fast_core.dll -Force

# 3. Instalar en el entorno virtual del proyecto
pip install --no-deps --no-build-isolation ../../../rust_core
```

Consulta [rust_core/README.md](../../../rust_core/README.md) para instrucciones completas en Linux/macOS y el catálogo de funciones exportadas.

## Instalación

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env
```

## Ejecución

### Modo demo offline (sin conexión a internet ni BD externa)

```powershell
multi-api-ingest --offline-demo --json-summary
```

### Modo APIs REST en vivo hacia SQLite local

```powershell
multi-api-ingest --json-summary
```

### Con PostgreSQL usando Podman o Docker

```powershell
# Levantar PostgreSQL 16 (con esquema api_hub inicializado)
podman compose up -d          # o: docker compose up -d

# Ejecutar ingesta hacia PostgreSQL
multi-api-ingest --backend postgres --json-summary
```

### En contenedor (`Containerfile` compatible con Podman y Docker)

```powershell
podman build -t multi-api-ingest:latest -f Containerfile .
podman run --rm --env-file .env multi-api-ingest:latest --offline-demo --json-summary
```

## Despliegue y carga en la nube (Guía Multi-Cloud: AWS, Azure y GCP)

Este hub posee **adaptadores nativos** en `src/multi_api/config.py` y `src/multi_api/storage.py` para **PostgreSQL administrado (`STORAGE_BACKEND=postgres` con TLS y detección automática `/cloudsql/...`)** en las 3 nubes **y para Google Cloud BigQuery (`ENABLE_BIGQUERY=true`, extra opcional `pip install -e ".[bigquery]"`)**, manteniendo activo en todo momento el allowlist anti-SSRF (`ALLOWED_API_HOSTS`, OWASP A10).

> **Soporte en el repositorio:**
> - **Nativo (PostgreSQL + `Containerfile`):** AWS RDS for PostgreSQL, Azure Database for PostgreSQL Flexible Server y GCP Cloud SQL for PostgreSQL.
> - **Nativo (Data Warehouse serverless en GCP):** carga directa a Google Cloud BigQuery (`ENABLE_BIGQUERY=true` → `<GCP_PROJECT_ID>.<BQ_DATASET>.unified_api_metrics`).
> - **Integración portable de archivo/cuarentena:** sincronización del resumen JSON (`--json-summary`) y cuarentena (`data/quarantine/`) hacia S3 / ADLS Gen2 / GCS.

### Matriz de equivalencias Multi-Cloud

| Capa del Hub Multi-API | AWS | Microsoft Azure | Google Cloud Platform (GCP) |
| :--- | :--- | :--- | :--- |
| **Archivado JSON / Cuarentena** | Amazon S3 (`s3://<BUCKET>/multi-api/quarantine/`) | ADLS Gen2 (`datalake/multi-api/quarantine/`) | Cloud Storage (`gs://<BUCKET>/multi-api/quarantine/`) |
| **Cómputo y Orquestación (Cron)** | Amazon ECS Fargate + EventBridge Scheduler | Azure Container Apps Jobs (Scheduled) | Cloud Run Jobs + Cloud Scheduler |
| **Base / Warehouse Destino** | Amazon RDS for PostgreSQL (nativo) | Azure Database for PostgreSQL Flexible Server (nativo) | Cloud SQL for PostgreSQL + **BigQuery (nativos)** |
| **Secretos (`POSTGRES_PASSWORD`, `*_API_KEY`) e IAM** | IAM Task Role / OIDC + AWS Secrets Manager | Entra ID Managed Identity + Azure Key Vault | ADC / Workload Identity Federation + Secret Manager |
| **Observabilidad y Auditoría** | CloudWatch Logs + `--json-summary` + `api_hub.ingestion_runs` | Azure Monitor / Log Analytics + `api_hub.ingestion_runs` | Cloud Logging + `api_hub.ingestion_runs` + BigQuery Jobs |

### Variables base con TLS y protección anti-SSRF (común a las 3 nubes)

```env
STORAGE_BACKEND=postgres
POSTGRES_HOST=<RDS_OR_AZURE_OR_CLOUDSQL_HOST>
POSTGRES_PORT=5432
POSTGRES_DB=multi_api_db
POSTGRES_USER=api_user
POSTGRES_PASSWORD=<managed-secret-from-vault>
POSTGRES_SSLMODE=verify-full
ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com
# Opcionales si usás planes comerciales (inyectar desde Secret Manager / Key Vault):
# WEATHER_API_KEY=<secret>
# FX_API_KEY=<secret>
# CATALOG_API_KEY=<secret>
```

---

### Integración en AWS

1. **Autenticación IAM / OIDC y carga de secretos en AWS Secrets Manager:**

   ```bash
   aws sts get-caller-identity

   aws secretsmanager create-secret --name "multi-api/postgres-password" --secret-string "<STRONG_DB_PASSWORD>" --region "<REGION>"
   # Opcional para claves de API privadas:
   aws secretsmanager create-secret --name "multi-api/weather-api-key" --secret-string "<OPTIONAL_API_KEY>" --region "<REGION>"
   ```

2. **Publicar `Containerfile` en ECR e inicializar el esquema `api_hub` en Amazon RDS for PostgreSQL:**

   ```bash
   aws ecr get-login-password --region "<REGION>" | docker login --username AWS --password-stdin "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com"
   docker build -t "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/multi-api-ingest:latest" -f Containerfile .
   docker push "<ACCOUNT_ID>.dkr.ecr.<REGION>.amazonaws.com/multi-api-ingest:latest"

   curl -sSL https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem -o rds-global-bundle.pem
   export STORAGE_BACKEND=postgres
   export POSTGRES_HOST="<RDS_ENDPOINT>"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="verify-full"
   export POSTGRES_SSLROOTCERT="$PWD/rds-global-bundle.pem"
   export POSTGRES_PASSWORD="$(aws secretsmanager get-secret-value --secret-id multi-api/postgres-password --query SecretString --output text --region <REGION>)"

   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   ```

3. **Ejecución programada en ECS Fargate + EventBridge y auditoría SQL:**

   ```bash
   aws ecs run-task \
     --cluster "<ECS_CLUSTER>" \
     --launch-type FARGATE \
     --task-definition multi-api-ingest-task \
     --network-configuration "awsvpcConfiguration={subnets=[<SUBNET_ID>],securityGroups=[<SG_ID>],assignPublicIp=DISABLED}" \
     --region "<REGION>"

   # Auditar métricas y fallos aislados (Bulkhead) en PostgreSQL
   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=verify-full sslrootcert=$POSTGRES_SSLROOTCERT" -f sql/02_analytics_queries.sql
   ```

   *(Nota de red: asegurar salida HTTPS 443 hacia los hosts de `ALLOWED_API_HOSTS` vía NAT Gateway; el cliente bloquea automáticamente `169.254.169.254` IMDS por OWASP A10.)*

---

### Integración en Microsoft Azure

1. **Autenticación Entra ID (`az login`), Key Vault y compilación en ACR:**

   ```bash
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"

   az keyvault secret set --vault-name "<KEY_VAULT>" --name "multi-api-pg-password" --value "<STRONG_DB_PASSWORD>"
   az acr build --registry "<ACR_NAME>" --image multi-api-ingest:latest --file Containerfile .
   ```

2. **Inicializar `sql/01_schema_postgres.sql` y ejecutar la ingesta contra Azure Database for PostgreSQL:**

   ```bash
   export STORAGE_BACKEND=postgres
   export POSTGRES_HOST="<PG_SERVER>.postgres.database.azure.com"
   export POSTGRES_PORT=5432
   export POSTGRES_SSLMODE="require"
   export POSTGRES_PASSWORD="$(az keyvault secret show --vault-name <KEY_VAULT> --name multi-api-pg-password --query value -o tsv)"

   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   psql "host=$POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/02_analytics_queries.sql
   ```

3. **Desplegar Azure Container Apps Job programado (Managed Identity + Key Vault):**

   ```bash
   az containerapp job create \
     --name multi-api-ingest-job \
     --resource-group "<RESOURCE_GROUP>" \
     --environment "<ACA_ENV>" \
     --trigger-type Schedule \
     --cron-expression "0 */6 * * *" \
     --image "<ACR_NAME>.azurecr.io/multi-api-ingest:latest" \
     --system-assigned \
     --secrets "pg-pass=keyvaultref:https://<KEY_VAULT>.vault.azure.net/secrets/multi-api-pg-password,identityref:system" \
     --env-vars "STORAGE_BACKEND=postgres" "POSTGRES_HOST=<PG_SERVER>.postgres.database.azure.com" "POSTGRES_PORT=5432" "POSTGRES_DB=multi_api_db" "POSTGRES_USER=api_user" "POSTGRES_SSLMODE=require" "POSTGRES_PASSWORD=secretref:pg-pass" "ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com" \
     --args "--backend" "postgres" "--strict" "--json-summary"

   az containerapp job start --name multi-api-ingest-job --resource-group "<RESOURCE_GROUP>"
   ```

---

### Integración en Google Cloud Platform (GCP) *(Cloud SQL + BigQuery Nativos)*

#### Opción A — Carga directa hacia Google Cloud BigQuery *(Nativo con `ENABLE_BIGQUERY=true`)*

1. Instalar el extra opcional de BigQuery y autenticarse con Application Default Credentials (ADC):

   ```powershell
   pip install -e ".[bigquery]"
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   ```

2. Crear el dataset en BigQuery (la tabla `unified_api_metrics` se crea/actualiza automáticamente con `WRITE_APPEND`):

   ```powershell
   bq mk --dataset --location=US "<PROJECT_ID>:multi_api_ingestion"
   ```

3. Activar BigQuery en `.env`, ejecutar la ingesta y validar en BigQuery:

   ```env
   ENABLE_BIGQUERY=true
   GCP_PROJECT_ID=<PROJECT_ID>
   BQ_DATASET=multi_api_ingestion
   BQ_TABLE=unified_api_metrics
   BQ_LOCATION=US
   ```

   ```powershell
   multi-api-ingest --strict --json-summary
   bq query --use_legacy_sql=false "SELECT source_api, COUNT(*) AS rows FROM `<PROJECT_ID>.multi_api_ingestion.unified_api_metrics` GROUP BY source_api"
   ```

#### Opción B — Cloud Run Job + Cloud SQL for PostgreSQL (y opcionalmente BigQuery en paralelo)

```bash
printf '%s' "<STRONG_DB_PASSWORD>" | gcloud secrets create multi-api-pg-password --data-file=-
gcloud builds submit --tag "<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/multi-api-ingest:latest" .

gcloud run jobs deploy multi-api-ingest-job \
  --image="<REGION>-docker.pkg.dev/<PROJECT_ID>/data-eng/multi-api-ingest:latest" \
  --region="<REGION>" \
  --service-account="sa-multi-api@<PROJECT_ID>.iam.gserviceaccount.com" \
  --set-cloudsql-instances="<PROJECT_ID>:<REGION>:<INSTANCE>" \
  --set-env-vars="STORAGE_BACKEND=postgres,POSTGRES_HOST=/cloudsql/<PROJECT_ID>:<REGION>:<INSTANCE>,POSTGRES_PORT=5432,POSTGRES_DB=multi_api_db,POSTGRES_USER=api_user,ENABLE_BIGQUERY=true,GCP_PROJECT_ID=<PROJECT_ID>,BQ_DATASET=multi_api_ingestion,BQ_TABLE=unified_api_metrics,ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com" \
  --set-secrets="POSTGRES_PASSWORD=multi-api-pg-password:latest" \
  --args="--backend,postgres,--strict,--json-summary"

gcloud run jobs execute multi-api-ingest-job --region="<REGION>"
```

## Pruebas (resiliencia + aislamiento de fallos + suite OWASP)

```powershell
pytest -v
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
