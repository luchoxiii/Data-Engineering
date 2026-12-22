# 09. Streaming de Eventos en Tiempo Real con Kafka y GCP

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline de streaming de eventos minoristas en tiempo real diseñado para **Apache Kafka**, **Google Cloud Pub/Sub**, **Google Cloud Dataflow (Apache Beam)** y **BigQuery**. Implementa contrato estricto JSON Schema v1.0, particionamiento determinístico por clave (`store_id`), **Dead-Letter Queue (DLQ)**, reintentos con backoff exponencial, deduplicación idempotente, ventanas **Tumbling de 1 minuto** con *watermark* y `allowed_lateness`, alertas operativas, controles **OWASP** y soporte **Podman / Docker**.

Incluye tanto el **pipeline productivo Apache Beam / Dataflow + scripts GCP + Kafka 3.8.1 KRaft** como un **broker particionado local (`--broker memory`)** para producir, consumir y medir latencia (`p50`/`p95`/`p99`) y throughput localmente sin costos cloud.

## Tipo de arquitectura

- **Patrón:** **Arquitectura Event-Driven Streaming (Kappa-Style Real-Time Pipeline: Producers → Partitioned Broker [Kafka / Pub/Sub] → Stream Processing [Dataflow / Beam] → Analytical Sink [BigQuery] + Dead-Letter Queue)**.
- **Por qué esta arquitectura:** desacopla productores de consumidores mediante un log particionado tolerante a fallos, procesa eventos en *event-time* con latencia de milisegundos, aísla mensajes corruptos en una DLQ sin detener el flujo continuo y habilita analítica y alertas SLA en tiempo real sobre BigQuery.

## Arquitectura y flujo de eventos

```mermaid
flowchart LR
    A["Productores (producer.py)"] -->|"Clave de partición: store_id"| B["Kafka / Google Pub/Sub\nTopic: retail.orders.raw (4 particiones)"]
    B --> C["Consumidor / Dataflow (Apache Beam)\nValidación JSON Schema v1.0 + Watermark"]
    C -->|"Inválidos / Too Late / Retries agotados"| D["DLQ Topic (retail.orders.dlq)\n+ Cuarentena sanitizada (CWE-1236)"]
    C -->|"Válidos + Deduplicados (event_id)"| E[("BigQuery: streaming_retail.events_processed\nPartición DATE(event_ts) + Cluster")]
    C -->|"Tumbling Windows 60s + Allowed Lateness 120s"| F[("BigQuery: streaming_retail.window_metrics_1m")]
    C -->|"SLA Error Rate / Late Spike"| G["Topic Alertas (retail.orders.alerts)"]
```

## Estructura del proyecto

```text
09-kafka-gcp-streaming/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── schemas/                 # order_event_v1.schema.json (additionalProperties: false)
├── scripts/                 # setup_gcp_streaming.{ps1,sh}, cleanup_gcp_streaming.{ps1,sh}
├── sql/                     # 01_bigquery_streaming_schema.sql, 02_realtime_monitoring_queries.sql
├── src/streaming_pipeline/  # config, schema, broker, producer, consumer, dataflow_pipeline, security, stream_validator, pipeline, logger
└── tests/                   # Streaming E2E, DLQ, ventanas event-time, Kafka/GCP y OWASP
```

## Decisiones arquitectónicas (ADR) y Aceleración Rust

| Decisión | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Arquitectura Kappa (*Event-Time* + Watermark + Allowed Lateness)** | Micro-batch en *processing-time* sin watermark | Maneja eventos fuera de orden con exactitud temporal (`ALLOWED_LATENESS_SECONDS=120`) y actualiza ventanas tumbling de 60s sin perder precisión. |
| **Contrato JSON Schema v1.0 + Dead-Letter Queue (`retail.orders.dlq`)** | Bloquear la partición ante *poison pills* | Aísla mensajes corruptos o vencidos sin detener el throughput del consumidor, habilitando replay auditado. |
| **Deduplicación *idempotent-at-sink* (`event_id`) + `QUALIFY`** | Asumir entrega *exactly-once* sin clave | Soporta entregas *at-least-once* de Kafka/Pub/Sub garantizando cero duplicados en lecturas analíticas de BigQuery. |
| **Particionado CRC32 y sanitización `CWE-1236` en Rust (`portfolio_fast_core`)** | Solo Python en el loop de alta frecuencia | Reduce la latencia por evento (`p50`/`p95`/`p99`) con paridad exacta y fallback automático a Python puro. |

## Estrategia de fallos, duplicados y eventos tardíos

- **Fallos de esquema y mensajes corruptos:** todo evento que exceda `MAX_EVENT_BYTES`, contenga JSON malformado, campos extra (`additionalProperties: false`), `amount <= 0`/`NaN`/`Inf` o fecha inválida se deriva inmediatamente al topic **`retail.orders.dlq`**, a la tabla `dlq_events` y a una cuarentena CSV deduplicada y sanitizada (`CWE-1236`) sin bloquear el consumo del resto de la partición.
- **Fallos transitorios del sink:** las escrituras se ejecutan con reintentos acotados (`MAX_RETRIES=3`) y backoff exponencial (`RETRY_BACKOFF_MS * 2^attempt`); si agotan los intentos, el evento pasa a la DLQ para reprocesamiento posterior.
- **Duplicados (*at-least-once delivery*):** cada evento lleva un `event_id` único; localmente se aplica `INSERT ... ON CONFLICT(event_id) DO NOTHING`, y en BigQuery la vista canónica `vw_events_deduplicated` garantiza semántica *exactly-once* en lectura mediante `QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingested_utc ASC) = 1`.
- **Eventos tardíos (*out-of-order event-time*):** el procesador mantiene un *watermark* basado en el máximo `event_ts` observado y aplica `ALLOWED_LATENESS_SECONDS=120`. Los eventos con retraso entre `60s` y `120s` actualizan su ventana tumbling histórica (`late_events_accepted`), mientras que los que superan el watermark se descartan a la DLQ (`late_events_dropped`) disparando alerta operativa.

## Controles de seguridad OWASP incluidos

- **A01 (`CWE-22`):** allowlist regex estricta en `validate_run_id()` y `safe_subpath()`; bucket de staging Dataflow privado con `--public-access-prevention` y `--uniform-bucket-level-access`.
- **A02 (`CWE-798`):** cero credenciales o tokens hardcodeados; `stream_validator.py` escanea esquemas, Beam, SQL, Compose y scripts GCP; autenticación cloud vía OAuth/ADC.
- **A03 (`CWE-20`, `CWE-78`, `CWE-89`, `CWE-1236`):** JSON Schema con `additionalProperties: false`, SQL 100% parametrizado, `[ValidatePattern]` / regex en scripts `.ps1`/`.sh` y sanitización anti-CSV Formula Injection ante espacios/saltos Unicode y `-inf`.
- **A04 / A05 (`CWE-400`, `CWE-250`):** límite `MAX_EVENT_BYTES` por mensaje, `Containerfile` no-root (`USER appuser`, UID `10001`), y broker Kafka `docker.io/apache/kafka:3.8.1` (versión fijada) en `127.0.0.1:9092` con `no-new-privileges:true`, `cap_drop: [ALL]` y `pids_limit: 512`.

## Instalación y ejecución local (sin costo cloud)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validar contrato JSON Schema, Dataflow Beam, DDL BigQuery, Compose y OWASP
stream-pipeline --validate-streaming

# 2. Ejecutar streaming local (1,500 eventos en 4 particiones: DLQ, dedup, ventanas y latencia p50/p95/p99)
stream-pipeline --events 1500 --partitions 4 --json-summary
```

## Despliegue y carga en la nube (Kafka local + GCP Pub/Sub, Dataflow y BigQuery)

### Opción A — Broker Apache Kafka 3.8.1 KRaft con Podman o Docker

```powershell
# Levantar Apache Kafka endurecido en 127.0.0.1:9092
podman compose up -d          # o: docker compose up -d

# Crear topics con 4 particiones dentro del broker
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.raw --partitions 4 --replication-factor 1
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.dlq --partitions 2 --replication-factor 1
```

### Opción B — Google Cloud Platform (Pub/Sub + Dataflow + BigQuery)

1. **Aprovisionar Pub/Sub (topic + DLQ + subscription), bucket privado Dataflow y dataset BigQuery:**

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp_streaming.ps1 -ProjectId "tu-proyecto-gcp" -StagingBucket "tu-bucket-dataflow-09"
   ```

   *(En Linux/macOS: `./scripts/setup_gcp_streaming.sh tu-proyecto-gcp tu-bucket-dataflow-09 us-central1`)*

2. **Autenticarse con ADC, crear las tablas particionadas en BigQuery e instalar el extra `gcp`:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "tu-proyecto-gcp"
   pip install -e ".[gcp]"

   # Reemplazar <PROJECT_ID> en sql/01_bigquery_streaming_schema.sql y ejecutarlo en BigQuery
   (Get-Content sql/01_bigquery_streaming_schema.sql -Raw).Replace("<PROJECT_ID>", "tu-proyecto-gcp") |
     bq query --use_legacy_sql=false --project_id="tu-proyecto-gcp"
   ```

3. **Desplegar el job streaming en Google Cloud Dataflow y publicar eventos de prueba en Pub/Sub:**

   ```powershell
   python -c "from streaming_pipeline.config import load_config; from streaming_pipeline.dataflow_pipeline import run_dataflow_streaming_job; run_dataflow_streaming_job(load_config(), runner='DataflowRunner')"

   # Publicar un evento válido de prueba hacia Pub/Sub
   gcloud pubsub topics publish retail-orders-raw --message='{"event_id":"EVT-CLOUD-0001","event_type":"order_created","order_id":"ORD-9001","customer_id":"CUST-0001","store_id":"STR-001","region":"LATAM_SOUTH","currency":"USD","amount":249.90,"event_ts":"2025-03-01T12:00:00Z","schema_version":"1.0"}'
   ```

4. **Monitorear latencia p95, throughput y tasa DLQ en BigQuery:**
   Ejecutar las consultas operativas de `sql/02_realtime_monitoring_queries.sql`.

5. **Limpieza total al terminar:**

   ```powershell
   .\scripts\cleanup_gcp_streaming.ps1 -ProjectId "tu-proyecto-gcp" -StagingBucket "tu-bucket-dataflow-09"
   ```

## Ejecución en contenedor (Podman o Docker)

```powershell
podman build -t kafka-gcp-streaming:latest -f Containerfile .
podman run --rm --env-file .env kafka-gcp-streaming:latest --events 1500 --json-summary
```

## Pruebas (validador, streaming end-to-end y suite OWASP)

```powershell
pytest -v
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
