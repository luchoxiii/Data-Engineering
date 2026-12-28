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

## Despliegue y carga en la nube (Multi-Cloud: Kafka + GCP Nativo y Equivalentes Portátiles en AWS y Microsoft Azure)

> **Cobertura nativa vs. portátil:** Este proyecto incluye **soporte nativo integrado** para **Apache Kafka** (`src/streaming_pipeline/broker.py` con `KafkaStreamBroker` + `SASL_SSL`/`SCRAM-SHA-256`, `docker-compose.yml` con Kafka 3.8.1 KRaft) y **Google Cloud Platform** (`scripts/setup_gcp_streaming.{ps1,sh}`, `scripts/cleanup_gcp_streaming.ps1`, `src/streaming_pipeline/dataflow_pipeline.py`, `sql/01_bigquery_streaming_schema.sql`, `sql/02_realtime_monitoring_queries.sql`). Gracias al protocolo estándar Kafka (`KAFKA_BOOTSTRAP_SERVERS` + `SASL_SSL` en `.env.example`) y al contrato `schemas/order_event.schema.json`, el mismo productor/consumidor se conecta directamente a **Amazon MSK** y **Azure Event Hubs (Kafka endpoint)**, con arquitecturas equivalentes portátiles usando **Kinesis/Managed Flink** en AWS y **Event Hubs + Stream Analytics / Fabric Real-Time Intelligence** en Azure.

### Matriz de equivalencias Multi-Cloud

| Capa / Capacidad | Google Cloud Platform (GCP — **Nativo**) | Amazon Web Services (AWS — **Nativo Kafka MSK / Portátil**) | Microsoft Azure (**Nativo Kafka Event Hubs / Portátil**) |
| :--- | :--- | :--- | :--- |
| **Broker / Event Bus + DLQ** | **Google Cloud Pub/Sub** (`retail-orders-raw`, `retail-orders-dlq`) + Kafka autogestionado | **Amazon MSK** (`SASL_SSL` directo vía `KafkaStreamBroker`) o **Amazon Kinesis Data Streams** + SQS DLQ | **Azure Event Hubs** (protocolo Kafka en puerto `9093` vía `KafkaStreamBroker`) + Event Hubs DLQ |
| **Procesamiento Streaming** | **Google Cloud Dataflow** (`src/streaming_pipeline/dataflow_pipeline.py` — Apache Beam) | **Amazon Managed Service for Apache Flink** (o Apache Beam / `stream-pipeline --broker kafka` en ECS/EKS) | **Azure Stream Analytics** / **Microsoft Fabric Eventstreams** (o `stream-pipeline --broker kafka` en AKS/Container Apps) |
| **Sink Analítico / Storage** | **BigQuery Streaming** (`streaming_retail.events_processed`, `window_metrics_1m`, `dlq_events`) + GCS staging | **Amazon Redshift Streaming Ingestion** / S3 Parquet (Firehose + Iceberg/Athena) | **Azure Data Explorer (KQL)** / Fabric Real-Time Eventhouse / Synapse + ADLS Gen2 |
| **Secretos e Identidad (IAM)** | OAuth / ADC + Service Account `sa-dataflow-streaming` + Pub/Sub Service Agent + Secret Manager | IAM Role / OIDC + MSK SCRAM/IAM Auth + AWS Secrets Manager | Microsoft Entra ID Managed Identity + Azure Key Vault (SASL credentials si aplica) |
| **Monitoreo y Alertas SLA** | `sql/02_realtime_monitoring_queries.sql` + Cloud Monitoring (Dataflow System Lag / DLQ rate) | Amazon CloudWatch Metrics (Consumer Lag, IteratorAge) + SNS Alerts | Azure Monitor / Application Insights + Action Groups |

### Opción Local — Broker Apache Kafka 3.8.1 KRaft endurecido (Podman o Docker)

```powershell
# Levantar Apache Kafka endurecido en 127.0.0.1:9092 (docker-compose.yml)
podman compose up -d          # o: docker compose up -d

# Crear topics con 4 particiones dentro del broker
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.raw --partitions 4 --replication-factor 1
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.dlq --partitions 2 --replication-factor 1
```

---

### Integración en Google Cloud Platform (GCP)

**Soporte nativo integrado en el repositorio** (`scripts/setup_gcp_streaming.{ps1,sh}`, `scripts/cleanup_gcp_streaming.ps1`, `src/streaming_pipeline/dataflow_pipeline.py`, `sql/01_bigquery_streaming_schema.sql`, `sql/02_realtime_monitoring_queries.sql`).

1. **Aprovisionar Pub/Sub (topic + DLQ + subscription + IAM de Pub/Sub Service Agent), bucket privado Dataflow, Service Account `sa-dataflow-streaming` y dataset BigQuery:**

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp_streaming.ps1 -ProjectId "<PROJECT_ID>" -StagingBucket "<BUCKET>" -Region "<GCP_REGION>"
   ```

   *(En Linux/macOS: `./scripts/setup_gcp_streaming.sh <PROJECT_ID> <BUCKET> <GCP_REGION>`)*

2. **Autenticarse con ADC (o Workload Identity Federation en CI/CD), crear las tablas particionadas en BigQuery e instalar el extra `gcp`:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   pip install -e ".[gcp]"

   # Reemplazar <PROJECT_ID> en sql/01_bigquery_streaming_schema.sql y ejecutarlo en BigQuery
   (Get-Content sql/01_bigquery_streaming_schema.sql -Raw).Replace("<PROJECT_ID>", "<PROJECT_ID>") |
     bq query --use_legacy_sql=false --project_id="<PROJECT_ID>"
   ```

3. **Desplegar el job streaming en Google Cloud Dataflow (con `use_public_ips=False` y `DATAFLOW_WORKER_SA`) y publicar un evento válido en Pub/Sub:**

   ```powershell
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:GCP_REGION = "<GCP_REGION>"
   $env:GCS_STAGING_BUCKET = "<BUCKET>"
   $env:DATAFLOW_WORKER_SA = "sa-dataflow-streaming@<PROJECT_ID>.iam.gserviceaccount.com"

   python -c "from streaming_pipeline.config import load_config; from streaming_pipeline.dataflow_pipeline import run_dataflow_streaming_job; run_dataflow_streaming_job(load_config(), runner='DataflowRunner')"

   gcloud pubsub topics publish retail-orders-raw --message='{"event_id":"EVT-CLOUD-0001","event_type":"order_created","order_id":"ORD-9001","customer_id":"CUST-0001","store_id":"STR-001","region":"LATAM_SOUTH","currency":"USD","amount":249.90,"event_ts":"2025-03-01T12:00:00Z","schema_version":"1.0"}'
   ```

4. **Monitorear latencia p95, throughput y tasa DLQ en BigQuery, y limpiar al terminar:**
   Ejecutar las consultas operativas de `sql/02_realtime_monitoring_queries.sql` y luego eliminar recursos con:

   ```powershell
   .\scripts\cleanup_gcp_streaming.ps1 -ProjectId "<PROJECT_ID>" -StagingBucket "<BUCKET>"
   ```

---

### Integración en AWS

**Adaptador Kafka nativo (`KafkaStreamBroker` sobre Amazon MSK `SASL_SSL`) + equivalente portátil serverless (Kinesis Data Streams + Managed Service for Apache Flink + Redshift/S3).**

1. **Autenticación IAM / SSO e instalación del extra `kafka` (`confluent-kafka`):**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   pip install -e ".[kafka]"
   ```

2. **Obtener los endpoints TLS/SASL de Amazon MSK y recuperar las credenciales SCRAM desde AWS Secrets Manager (sin secretos en el repo):**

   ```powershell
   aws kafka get-bootstrap-brokers --cluster-arn "arn:aws:kafka:<AWS_REGION>:<ACCOUNT_ID>:cluster/<MSK_CLUSTER>/<UUID>" --region <AWS_REGION>
   $mskSecret = aws secretsmanager get-secret-value --secret-id "AmazonMSK_retail_streaming" --region <AWS_REGION> --query SecretString --output text | ConvertFrom-Json
   ```

3. **Ejecutar el pipeline `stream-pipeline` directamente contra Amazon MSK usando `SASL_SSL` + `SCRAM-SHA-256` (contrato `schemas/order_event.schema.json`, DLQ `retail.orders.dlq`, ventanas 60s y alertas):**

   ```powershell
   $env:STREAM_BROKER_MODE = "kafka"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<MSK_BROKER_1>:9096,<MSK_BROKER_2>:9096"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-256"
   $env:KAFKA_SASL_USERNAME = $mskSecret.username
   $env:KAFKA_SASL_PASSWORD = $mskSecret.password
   stream-pipeline --broker kafka --events 1500 --partitions 4 --json-summary
   ```

4. **Alternativa gestionada / sink analítico AWS:** desplegar `Containerfile` en **Amazon ECS Fargate / EKS** con IAM Task Role, o portar el procesamiento de ventanas a **Amazon Managed Service for Apache Flink** consumiendo de MSK / **Amazon Kinesis Data Streams** y escribiendo a **Amazon Redshift Streaming Ingestion** o **S3 Parquet** (via Data Firehose) con alertas en **CloudWatch + SNS**.

---

### Integración en Microsoft Azure

**Adaptador Kafka nativo (`KafkaStreamBroker` sobre Azure Event Hubs Kafka endpoint `9093`) + equivalente portátil (Event Hubs + Azure Stream Analytics / Fabric Eventstreams + Azure Data Explorer).**

1. **Autenticación con Microsoft Entra ID (`az login`), aprovisionamiento de Event Hubs (Standard/Premium con soporte Kafka) y Azure Key Vault:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az eventhubs namespace create --name "<EH_NAMESPACE>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --sku Standard
   az eventhubs eventhub create --name "retail.orders.raw" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 4
   az eventhubs eventhub create --name "retail.orders.dlq" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 2
   az eventhubs eventhub create --name "retail.orders.alerts" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 2
   ```

2. **Recuperar la cadena de conexión SAS desde Azure Key Vault (nunca hardcodearla) y conectar `stream-pipeline` vía Kafka `SASL_SSL` (`PLAIN`):**

   ```powershell
   pip install -e ".[kafka]"
   $ehConn = az keyvault secret show --vault-name "<KEYVAULT_NAME>" --name "eventhubs-retail-conn" --query value -o tsv

   $env:STREAM_BROKER_MODE = "kafka"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<EH_NAMESPACE>.servicebus.windows.net:9093"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "PLAIN"
   $env:KAFKA_SASL_USERNAME = '$ConnectionString'
   $env:KAFKA_SASL_PASSWORD = $ehConn
   stream-pipeline --broker kafka --events 1500 --partitions 4 --json-summary
   ```

3. **Procesamiento y sink analítico administrado en Azure:** desplegar `Containerfile` en **Azure Container Apps / AKS** con Managed Identity, o portar la agregación de ventanas tumbling de 60s (`ALLOWED_LATENESS_SECONDS=120`) a **Azure Stream Analytics** / **Microsoft Fabric Eventstreams** entregando hacia **Azure Data Explorer (KQL)** / **Synapse** y almacenando eventos crudos/DLQ en **ADLS Gen2** (Event Hubs Capture), con alertas SLA en **Azure Monitor**.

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
