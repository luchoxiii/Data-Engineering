# 09. Real-Time Event Streaming with Apache Kafka & GCP

> **Language:** [Español](README.md) | **English**

Real-time retail event streaming pipeline targeting **Apache Kafka**, **Google Cloud Pub/Sub**, **Google Cloud Dataflow (Apache Beam)**, and **BigQuery**. Enforces a strict v1.0 JSON Schema contract, deterministic key partitioning (`store_id`), **Dead-Letter Queue (DLQ)** routing, bounded exponential-backoff retries, idempotent deduplication, **1-minute tumbling event-time windows** with watermark & `allowed_lateness`, operational alerts, **OWASP** hardening, and **Podman / Docker** support.

Includes both **production Apache Beam / Dataflow + GCP scripts + hardened Kafka 3.8.1 KRaft Compose** and a **zero-cost local partitioned broker (`--broker memory`)** to measure end-to-end latency (`p50`/`p95`/`p99`) and throughput locally.

## Architecture Pattern

- **Pattern:** **Event-Driven Streaming Architecture (Kappa-Style Real-Time Pipeline: Producers → Partitioned Broker [Kafka / Pub/Sub] → Stream Processing [Dataflow / Beam] → Analytical Sink [BigQuery] + Dead-Letter Queue)**.
- **Why this pattern:** decouples event producers from analytical consumers via a fault-tolerant partitioned log, processes out-of-order events in event-time with millisecond latency, isolates malformed records into a DLQ without halting ingestion, and powers real-time SLA monitoring in BigQuery.

## Event Flow Architecture

```mermaid
flowchart LR
    A["Producers (producer.py)"] -->|"Partition key: store_id"| B["Kafka / Google Pub/Sub\nTopic: retail.orders.raw (4 partitions)"]
    B --> C["Consumer / Dataflow (Apache Beam)\nJSON Schema v1.0 + Watermark"]
    C -->|"Invalid / Too Late / Retries exhausted"| D["DLQ Topic (retail.orders.dlq)\n+ Sanitized Quarantine CSV (CWE-1236)"]
    C -->|"Valid + Deduplicated (event_id)"| E[("BigQuery: streaming_retail.events_processed\nPartitioned DATE(event_ts) + Clustered")]
    C -->|"60s Tumbling Windows + 120s Allowed Lateness"| F[("BigQuery: streaming_retail.window_metrics_1m")]
    C -->|"SLA Error Rate / Late Spike"| G["Alerts Topic (retail.orders.alerts)"]
```

## Project Structure

```text
09-kafka-gcp-streaming/
├── README.md / README.en.md
├── .env.example · Containerfile · docker-compose.yml · pyproject.toml
├── schemas/                 # order_event_v1.schema.json (additionalProperties: false)
├── scripts/                 # setup_gcp_streaming.{ps1,sh}, cleanup_gcp_streaming.{ps1,sh}
├── sql/                     # 01_bigquery_streaming_schema.sql, 02_realtime_monitoring_queries.sql
├── src/streaming_pipeline/  # config, schema, broker, producer, consumer, dataflow_pipeline, security, stream_validator, pipeline, logger
└── tests/                   # E2E streaming, DLQ, event-time windows, Kafka/GCP & OWASP suite
```

## Architectural Decisions (ADR) & Rust Acceleration

| Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Kappa Event-Time Architecture (Watermark + Allowed Lateness)** | Processing-time micro-batches without watermark | Handles out-of-order events accurately (`ALLOWED_LATENESS_SECONDS=120`), updating 60s tumbling windows reliably. |
| **Strict JSON Schema v1.0 + Dead-Letter Queue (`retail.orders.dlq`)** | Halting partition consumption on poison pills | Isolates malformed/oversized/too-late payloads without blocking healthy stream throughput. |
| **Idempotent Sink Deduplication (`event_id`) + BigQuery `QUALIFY`** | Assuming end-to-end exactly-once without keys | Safely absorbs at-least-once Kafka/Pub/Sub deliveries with zero analytical duplicates. |
| **Rust `portfolio_fast_core` CRC32 Partitioning & `CWE-1236`** | Pure-Python hot loop | Cuts per-event serialization/partitioning latency (`p50`/`p95`/`p99`) with transparent pure-Python fallback. |

## Failure, Duplicate & Late-Event Handling

- **Schema & poison-pill failures:** oversized payloads (`> MAX_EVENT_BYTES`), malformed JSON, unknown fields (`additionalProperties: false`), non-finite/negative amounts, or invalid timestamps are routed immediately to `retail.orders.dlq`, `dlq_events`, and a deduplicated, CSV-sanitized quarantine file (`CWE-1236`) without blocking partition progress.
- **Transient sink failures:** writes retry with bounded exponential backoff (`MAX_RETRIES=3`), routing to DLQ if retries are exhausted.
- **Duplicates (at-least-once delivery):** deduplicated idempotently by `event_id` (`ON CONFLICT(event_id) DO NOTHING` locally; `vw_events_deduplicated` via `QUALIFY ROW_NUMBER()` in BigQuery).
- **Late-arriving events:** event-time watermark tracks `max_event_ts` with `ALLOWED_LATENESS_SECONDS=120`; events within allowed lateness update historical tumbling windows (`late_events_accepted`), while overly late events are routed to DLQ (`late_events_dropped`) with an operational alert.

## OWASP Security Controls

- **A01 (`CWE-22`):** strict regex allowlists on `validate_run_id()` and `safe_subpath()`; private GCS Dataflow staging bucket (`--public-access-prevention`, `--uniform-bucket-level-access`).
- **A02 (`CWE-798`):** zero hardcoded secrets; `stream_validator.py` scans schemas, Beam code, SQL, Compose, and GCP scripts; OAuth/ADC authentication.
- **A03 / A04 / A05:** strict JSON Schema (`additionalProperties: false`), parameterized SQL, `[ValidatePattern]` on GCP scripts, Unicode/newline-safe CSV Formula Injection guard (`CWE-1236`), `MAX_EVENT_BYTES` DoS cap, non-root `Containerfile` (`USER appuser`), and hardened pinned Kafka `docker.io/apache/kafka:3.8.1` (`127.0.0.1:9092`, `no-new-privileges:true`, `cap_drop: [ALL]`, `pids_limit: 512`).

## Setup & Local Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validate JSON Schema, Dataflow Beam pipeline, BigQuery SQL, Compose & OWASP controls
stream-pipeline --validate-streaming

# 2. Run local 4-partition streaming benchmark (1,500 events with DLQ, dedup, windows & p50/p95/p99)
stream-pipeline --events 1500 --partitions 4 --json-summary

# 3. Run unit, streaming & OWASP red-team tests
pytest -v
```

## Cloud Deployment & Data Loading (Multi-Cloud: Native Kafka + GCP & Portable AWS / Microsoft Azure Equivalents)

> **Native vs. Portable Coverage:** This repository ships **built-in native adapters and scripts** for **Apache Kafka** (`src/streaming_pipeline/broker.py` with `KafkaStreamBroker` + `SASL_SSL`/`SCRAM-SHA-256`, hardened `docker-compose.yml` Kafka 3.8.1 KRaft) and **Google Cloud Platform** (`scripts/setup_gcp_streaming.{ps1,sh}`, `scripts/cleanup_gcp_streaming.ps1`, `src/streaming_pipeline/dataflow_pipeline.py`, `sql/01_bigquery_streaming_schema.sql`, `sql/02_realtime_monitoring_queries.sql`). Because `KafkaStreamBroker` speaks standard Kafka over `SASL_SSL` (configured via `.env.example`) and enforces `schemas/order_event.schema.json`, the same producer/consumer connects directly to **Amazon MSK** and **Azure Event Hubs (Kafka endpoint)**, with portable serverless equivalents on **AWS Kinesis + Managed Flink** and **Azure Event Hubs + Stream Analytics / Fabric Real-Time Intelligence**.

### Multi-Cloud Service Mapping Table

| Layer / Capability | Google Cloud Platform (GCP — **Native**) | Amazon Web Services (AWS — **Native Kafka MSK / Portable**) | Microsoft Azure (**Native Kafka Event Hubs / Portable**) |
| :--- | :--- | :--- | :--- |
| **Broker / Event Bus + DLQ** | **Google Cloud Pub/Sub** (`retail-orders-raw`, `retail-orders-dlq`) + self-managed Kafka | **Amazon MSK** (`SASL_SSL` direct via `KafkaStreamBroker`) or **Amazon Kinesis Data Streams** + SQS DLQ | **Azure Event Hubs** (Kafka endpoint on port `9093` via `KafkaStreamBroker`) + Event Hubs DLQ |
| **Stream Processing** | **Google Cloud Dataflow** (`src/streaming_pipeline/dataflow_pipeline.py` — Apache Beam) | **Amazon Managed Service for Apache Flink** (or Apache Beam / `stream-pipeline --broker kafka` on ECS/EKS) | **Azure Stream Analytics** / **Microsoft Fabric Eventstreams** (or `stream-pipeline --broker kafka` on AKS/Container Apps) |
| **Analytical Sink / Storage** | **BigQuery Streaming** (`streaming_retail.events_processed`, `window_metrics_1m`, `dlq_events`) + GCS staging | **Amazon Redshift Streaming Ingestion** / S3 Parquet (Data Firehose + Iceberg/Athena) | **Azure Data Explorer (KQL)** / Fabric Eventhouse / Synapse + ADLS Gen2 |
| **Secrets & IAM Auth** | OAuth / ADC + Service Account `sa-dataflow-streaming` + Pub/Sub Service Agent + Secret Manager | IAM Role / OIDC + MSK SCRAM/IAM Auth + AWS Secrets Manager | Microsoft Entra ID Managed Identity + Azure Key Vault (SASL credentials when required) |
| **Monitoring & SLA Alerts** | `sql/02_realtime_monitoring_queries.sql` + Cloud Monitoring (Dataflow System Lag / DLQ rate) | Amazon CloudWatch Metrics (Consumer Lag, IteratorAge) + SNS Alerts | Azure Monitor / Application Insights + Action Groups |

### Local Option — Hardened Apache Kafka 3.8.1 KRaft (Podman or Docker)

```powershell
podman compose up -d          # or: docker compose up -d
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.raw --partitions 4 --replication-factor 1
podman exec streaming_kafka_broker /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists `
  --topic retail.orders.dlq --partitions 2 --replication-factor 1
```

---

### Google Cloud Platform (GCP) Integration

**Built-in repo support** (`scripts/setup_gcp_streaming.{ps1,sh}`, `scripts/cleanup_gcp_streaming.ps1`, `src/streaming_pipeline/dataflow_pipeline.py`, `sql/01_bigquery_streaming_schema.sql`, `sql/02_realtime_monitoring_queries.sql`).

1. **Provision Pub/Sub (topic + DLQ + subscription + Pub/Sub Service Agent IAM), private GCS staging bucket, least-privilege Dataflow worker SA (`sa-dataflow-streaming`), and BigQuery dataset:**

   ```powershell
   gcloud auth login
   .\scripts\setup_gcp_streaming.ps1 -ProjectId "<PROJECT_ID>" -StagingBucket "<BUCKET>" -Region "<GCP_REGION>"
   ```

   *(On Linux/macOS: `./scripts/setup_gcp_streaming.sh <PROJECT_ID> <BUCKET> <GCP_REGION>`)*

2. **Authenticate via ADC (or Workload Identity Federation in CI/CD), create BigQuery streaming tables, and install GCP extras:**

   ```powershell
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   pip install -e ".[gcp]"

   (Get-Content sql/01_bigquery_streaming_schema.sql -Raw).Replace("<PROJECT_ID>", "<PROJECT_ID>") |
     bq query --use_legacy_sql=false --project_id="<PROJECT_ID>"
   ```

3. **Launch the Dataflow streaming job (`use_public_ips=False` + `DATAFLOW_WORKER_SA`) and publish a test event to Pub/Sub:**

   ```powershell
   $env:GCP_PROJECT_ID = "<PROJECT_ID>"
   $env:GCP_REGION = "<GCP_REGION>"
   $env:GCS_STAGING_BUCKET = "<BUCKET>"
   $env:DATAFLOW_WORKER_SA = "sa-dataflow-streaming@<PROJECT_ID>.iam.gserviceaccount.com"

   python -c "from streaming_pipeline.config import load_config; from streaming_pipeline.dataflow_pipeline import run_dataflow_streaming_job; run_dataflow_streaming_job(load_config(), runner='DataflowRunner')"

   gcloud pubsub topics publish retail-orders-raw --message='{"event_id":"EVT-CLOUD-0001","event_type":"order_created","order_id":"ORD-9001","customer_id":"CUST-0001","store_id":"STR-001","region":"LATAM_SOUTH","currency":"USD","amount":249.90,"event_ts":"2025-03-01T12:00:00Z","schema_version":"1.0"}'
   ```

4. **Monitor p95 lag & DLQ SLA in BigQuery and clean up afterwards:**
   Execute `sql/02_realtime_monitoring_queries.sql` in BigQuery, then tear down resources with:

   ```powershell
   .\scripts\cleanup_gcp_streaming.ps1 -ProjectId "<PROJECT_ID>" -StagingBucket "<BUCKET>"
   ```

---

### AWS Integration

**Built-in Kafka adapter (`KafkaStreamBroker` over Amazon MSK `SASL_SSL`) + portable serverless equivalent (Kinesis Data Streams + Managed Service for Apache Flink + Redshift/S3).**

1. **Authenticate via IAM / SSO and install the `kafka` extra (`confluent-kafka`):**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   pip install -e ".[kafka]"
   ```

2. **Discover Amazon MSK TLS/SASL endpoints and retrieve SCRAM credentials from AWS Secrets Manager (zero repo secrets):**

   ```powershell
   aws kafka get-bootstrap-brokers --cluster-arn "arn:aws:kafka:<AWS_REGION>:<ACCOUNT_ID>:cluster/<MSK_CLUSTER>/<UUID>" --region <AWS_REGION>
   $mskSecret = aws secretsmanager get-secret-value --secret-id "AmazonMSK_retail_streaming" --region <AWS_REGION> --query SecretString --output text | ConvertFrom-Json
   ```

3. **Run `stream-pipeline` directly against Amazon MSK with `SASL_SSL` + `SCRAM-SHA-256` (enforcing `schemas/order_event.schema.json`, `retail.orders.dlq`, 60s tumbling windows & alerts):**

   ```powershell
   $env:STREAM_BROKER_MODE = "kafka"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<MSK_BROKER_1>:9096,<MSK_BROKER_2>:9096"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-256"
   $env:KAFKA_SASL_USERNAME = $mskSecret.username
   $env:KAFKA_SASL_PASSWORD = $mskSecret.password
   stream-pipeline --broker kafka --events 1500 --partitions 4 --json-summary
   ```

4. **Managed stream compute & analytical sink on AWS:** run `Containerfile` on **Amazon ECS Fargate / EKS** with an IAM Task Role, or port windowed aggregations to **Amazon Managed Service for Apache Flink** reading from MSK / **Amazon Kinesis Data Streams** and sinking to **Amazon Redshift Streaming Ingestion** or **S3 Parquet** (via Data Firehose) with **CloudWatch + SNS** SLA alerts.

---

### Microsoft Azure Integration

**Built-in Kafka adapter (`KafkaStreamBroker` over Azure Event Hubs Kafka endpoint `9093`) + portable equivalent (Event Hubs + Azure Stream Analytics / Fabric Eventstreams + Azure Data Explorer).**

1. **Authenticate via Microsoft Entra ID (`az login`), provision Event Hubs (Standard/Premium with Kafka support), and configure Azure Key Vault:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   az eventhubs namespace create --name "<EH_NAMESPACE>" --resource-group "<RG>" --location "<AZURE_LOCATION>" --sku Standard
   az eventhubs eventhub create --name "retail.orders.raw" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 4
   az eventhubs eventhub create --name "retail.orders.dlq" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 2
   az eventhubs eventhub create --name "retail.orders.alerts" --namespace-name "<EH_NAMESPACE>" --resource-group "<RG>" --partition-count 2
   ```

2. **Fetch the SAS connection string from Azure Key Vault (never hardcode it) and run `stream-pipeline` over Kafka `SASL_SSL` (`PLAIN`):**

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

3. **Managed stream compute & analytical sink on Azure:** deploy `Containerfile` to **Azure Container Apps / AKS** with Managed Identity, or port 60s tumbling windows (`ALLOWED_LATENESS_SECONDS=120`) to **Azure Stream Analytics** / **Microsoft Fabric Eventstreams** writing to **Azure Data Explorer (KQL)** / **Synapse** and archiving raw/DLQ streams to **ADLS Gen2** (Event Hubs Capture) with **Azure Monitor** alerts.

## Container Execution (Podman or Docker)

```powershell
podman build -t kafka-gcp-streaming:latest -f Containerfile .
podman run --rm --env-file .env kafka-gcp-streaming:latest --events 1500 --json-summary
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
