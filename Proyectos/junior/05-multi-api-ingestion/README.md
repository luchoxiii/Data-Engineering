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

## Despliegue y carga en la nube (PostgreSQL administrado y GCP BigQuery)

Este hub soporta carga directa en **PostgreSQL administrado** (AWS RDS / Cloud SQL / Azure PostgreSQL) y/o **Google Cloud BigQuery**:

### Opción 1 — Carga hacia PostgreSQL administrado (TLS obligatorio)

1. Configurar `.env` (o secretos del runner) manteniendo el allowlist anti-SSRF explícito (`ALLOWED_API_HOSTS`):

   ```env
   STORAGE_BACKEND=postgres
   POSTGRES_HOST=tu-instancia.region.rds.amazonaws.com
   POSTGRES_PORT=5432
   POSTGRES_DB=multi_api_db
   POSTGRES_USER=api_user
   POSTGRES_PASSWORD=<secreto-gestionado>
   POSTGRES_SSLMODE=verify-full
   ALLOWED_API_HOSTS=api.open-meteo.com,api.frankfurter.dev,dummyjson.com
   ```

2. Inicializar el esquema `api_hub` y ejecutar la ingesta en vivo (`--strict` falla con código distinto de 0 si alguna API falla):

   ```powershell
   psql "host=$env:POSTGRES_HOST port=5432 dbname=multi_api_db user=api_user sslmode=require" -f sql/01_schema_postgres.sql
   multi-api-ingest --backend postgres --strict --json-summary
   ```

### Opción 2 — Carga adicional hacia Google Cloud BigQuery

1. Instalar el extra opcional de BigQuery y autenticarse con Application Default Credentials:

   ```powershell
   pip install -e ".[bigquery]"
   gcloud auth application-default login
   gcloud config set project "tu-proyecto-gcp"
   ```

2. Crear el dataset en BigQuery (la tabla destino se crea/actualiza automáticamente con `WRITE_APPEND`):

   ```powershell
   bq mk --dataset --location=US "tu-proyecto-gcp:multi_api_ingestion"
   ```

3. Activar BigQuery en `.env` y ejecutar la ingesta:

   ```env
   ENABLE_BIGQUERY=true
   GCP_PROJECT_ID=tu-proyecto-gcp
   BQ_DATASET=multi_api_ingestion
   BQ_TABLE=unified_api_metrics
   ```

   ```powershell
   multi-api-ingest --strict --json-summary
   bq query --use_legacy_sql=false "SELECT source_api, COUNT(*) AS rows FROM ``tu-proyecto-gcp.multi_api_ingestion.unified_api_metrics`` GROUP BY source_api"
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
