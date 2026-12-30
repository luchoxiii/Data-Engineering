# 12. Plataforma Fintech en Tiempo Real (Kafka + Apache Flink + Delta Lake + BigQuery/Redshift)

> **Idioma / Language:** **Español** | [English](README.en.md)

Plataforma **Nivel Senior** de procesamiento de transacciones financieras sintéticas en tiempo real con detección de fraude **stateful** (ventanas deslizantes + CEP de viaje imposible + anomalías de monto y categoría de alto riesgo), auditoría histórica inmutable en **Delta Lake**, serving analítico en **BigQuery/Redshift**, cumplimiento **PCI-DSS** (cero PANs reales, tokens `SHA-256`) y pruebas de carga con medición de latencia `p50/p95/p99`, throughput y precisión/recall de reglas.

---

## Tipo de arquitectura

**Plataforma Fintech Event-Driven Stateful (Apache Kafka + Apache Flink CEP/Sliding Windows + Delta Lake Auditoría Inmutable + BigQuery/Redshift Serving + Motor de Alertas Antifraude)**

```mermaid
flowchart TB
    subgraph TB1["Trust Boundary 1: Emisión Tokenizada & Broker Event-Driven"]
        TX["Transacciones Tokenizadas<br/>(PCI-DSS: ACC-SYN / TOK · Sin PAN Real)"]
        KAFKA["Apache Kafka KRaft<br/>(acks=all · SASL/TLS · Partición CRC32)"]
    end

    subgraph TB2["Trust Boundary 2: Motor Stateful Event-Time CEP"]
        CEP["Stateful Event-Time CEP<br/>(Watermarks · Dedup tx_id · Luhn Anti-PAN)"]
        RULES["4 Reglas Antifraude & Retracciones Retroactivas<br/>(Velocity 60s · Impossible Travel 180s · High Amount · Risk MCC)"]
    end

    subgraph TB3["Trust Boundary 3: Outbox Transaccional & Ledger Inmutable"]
        OUTBOX["Transactional Outbox<br/>(Alertas fintech.fraud.alerts · Idempotente)"]
        DELTA["Delta Lake Ledger<br/>(transactions_hist · _delta_log · Atomic Replay)"]
    end

    subgraph TB4["Trust Boundary 4: Serving Analítico & Cuarentena PCI"]
        SERVING["Serving Analítico & BI<br/>(SQLite WAL / BigQuery / Redshift)"]
        DLQ["DLQ Redactado PCI<br/>(fintech.transactions.dlq · CSV CWE-1236)"]
    end

    TX --> KAFKA
    KAFKA --> CEP
    CEP -- "PAN / Inválidos / Late" --> DLQ
    CEP --> RULES
    RULES --> OUTBOX
    RULES --> DELTA
    OUTBOX --> SERVING
    DELTA --> SERVING
    DELTA -. "Atomic Replay (--reprocess)" .-> CEP
```

---

## Entregables implementados

- **Contrato de eventos y PCI-DSS:** [schemas/transaction_event_v1.schema.json](schemas/transaction_event_v1.schema.json) (`additionalProperties: false`, cuentas sintéticas `ACC-SYN-...` y tokens `TOK-...`; bloqueo automático Luhn anti-PAN en `security.py`).
- **Jobs Apache Flink productivos (`flink/`):**
  - [flink/fraud_detection_job.sql](flink/fraud_detection_job.sql): Flink SQL con `WATERMARK`, ventana deslizante `HOP` 60s y patrón CEP `MATCH_RECOGNIZE` de viaje imposible.
  - [flink/pyflink_job.py](flink/pyflink_job.py): job PyFlink Table API con checkpointing `EXACTLY_ONCE` en RocksDB y TTL de estado 24h.
- **Motor local stateful acelerado con Rust (`src/fintech_platform/`):**
  - `schema.py` + `producer.py` acelerados con **`orjson`** (Rust SIMD JSON) y `broker.py` + `security.py` con **`portfolio_fast_core`** (`crc32_partition`, `SHA-256`, `CWE-1236`), con fallback automático a Python puro.
  - `flink_engine.py`: watermarks por partición, deduplicación `tx_id` previa a mutación de estado (evita falsos positivos de velocidad), 4 reglas antifraude con cálculo exacto de **Precisión / Recall / F1**, persistencia inmutable **Delta Lake** y re-procesamiento determinístico (`--reprocess`).
- **Almacenamiento analítico, BI y garantías:**
  - [sql/01_bigquery_redshift_ddl.sql](sql/01_bigquery_redshift_ddl.sql) (BigQuery DDL), [sql/02_fintech_analytics_bi.sql](sql/02_fintech_analytics_bi.sql) (BigQuery BI), [sql/03_redshift_ddl.sql](sql/03_redshift_ddl.sql) (Amazon Redshift Provisioned/Serverless DDL), [sql/04_redshift_analytics_bi.sql](sql/04_redshift_analytics_bi.sql) (Redshift BI), [dashboards/fintech_fraud_dashboard.json](dashboards/fintech_fraud_dashboard.json) y [docs/GUARANTEES_AND_REPROCESSING.md](docs/GUARANTEES_AND_REPROCESSING.md).
- **Stack endurecido:** [compose.yaml](compose.yaml) (Kafka KRaft dual-listener + Flink JobManager/TaskManager en `127.0.0.1`, `no-new-privileges`, `cap_drop: [ALL]`), [Containerfile.flink](Containerfile.flink) (Flink 1.19 + `flink-sql-connector-kafka`, `USER flink`) y [Containerfile](Containerfile) rootless (`USER appuser`).

---

## Ejecución local reproducible y pruebas de carga

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Auditar Flink SQL/PyFlink, Kafka Compose, PCI-DSS y OWASP (11 controles)
fintech-platform --validate-fintech

# 2. Ejecutar stream de 2,000 transacciones con detección antifraude y métricas P/R/F1
fintech-platform --events 2000 --json-summary

# 3. Prueba de carga (10,000 transacciones en tiempo real)
fintech-platform --load-test --json-summary

# 4. Re-procesar ledger histórico Delta Lake sin duplicar transacciones ni alertas
fintech-platform --reprocess --json-summary

# 5. Ejecutar pruebas funcionales, carga y seguridad PCI/OWASP
pytest -q
```

---

## Integración y Aceleración con Rust

Este proyecto acelera su ruta crítica de streaming y sanitización mediante el crate nativo compartido [`portfolio_fast_core`](../../../rust_core/README.md) (`cdylib` + `ctypes` C-ABI, cero dependencias externas en Rust) y **`orjson`** (JSON SIMD en Rust, incluido en las dependencias base y el extra `.[rust]`):

- **Módulos y primitivas aceleradas en `src/fintech_platform/`:**
  - `src/fintech_platform/broker.py`: importa `crc32_partition` desde `portfolio_fast_core` para el particionado determinístico compatible con Kafka por clave de cuenta/transacción.
  - `src/fintech_platform/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos vía `hash_token_sha256`, `sanitize_csv_value` y `sanitize_csv_values_batch`), usados por `src/fintech_platform/flink_engine.py` para tokenización SHA-256 y sanitización `CWE-1236` de DLQ/CSV.
  - `src/fintech_platform/schema.py` y `src/fintech_platform/flink_engine.py`: utilizan `orjson` (`dumps`/`loads` y `OPT_SORT_KEYS`) para serialización/validación de eventos en tiempo real y hashes canónicos del ledger Delta.
- **Compilación e instalación de `rust_core` (opcional):**
  ```powershell
  # Windows (PowerShell 5.1+, desde la raíz de este proyecto)
  Push-Location ..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Contenedores (desde la raíz de este proyecto)
  (cd ../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../rust_core
  ```
  *(En macOS copiar `libportfolio_fast_core.dylib`. Para instalar el extra `orjson`, usar `pip install -e ".[rust]"`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si `portfolio_fast_core` o `orjson` no están disponibles (p. ej. contenedores rootless o CI sin toolchain Rust), el motor cae automáticamente a Python puro (`zlib.crc32`, `hashlib`, sanitización `CWE-1236` y `json` stdlib) con paridad completa y sin requerir compilación externa. El estado en tiempo de ejecución se incluye en `--json-summary` (`rust_acceleration`) y vía:
  ```powershell
  python -c "from fintech_platform.security import rust_acceleration_status; print(rust_acceleration_status())"
  fintech-platform --events 2000 --json-summary
  ```

---

## Despliegue y carga en la nube

> **Cobertura nativa vs. portátil en este repositorio:** Este proyecto incluye **conectores nativos** para **Apache Kafka** (`confluent-kafka` con TLS/`SASL_SSL`), **Apache Flink 1.19** (`flink/fraud_detection_job.sql`, `flink/pyflink_job.py`, `Containerfile.flink`, `compose.yaml`), **Google BigQuery** (`google-cloud-bigquery` + `sql/01_bigquery_redshift_ddl.sql` + `sql/02_fintech_analytics_bi.sql`) y **Amazon Redshift** (`psycopg[binary]` TLS `require` + `sql/03_redshift_ddl.sql` + `sql/04_redshift_analytics_bi.sql`), automatizados con `scripts/deploy_fintech.ps1`. En **Microsoft Azure**, la integración utiliza el **endpoint Kafka-compatible de Azure Event Hubs** (consumido de forma directa por el cliente `confluent-kafka` y Flink) junto con equivalentes portátiles de cómputo y serving (AKS/HDInsight on AKS + ADLS Gen2 Delta + Synapse/Fabric/Azure Databricks).

### Matriz de equivalencias Multi-Cloud

| Capacidad | AWS | Microsoft Azure | Google Cloud Platform (GCP) | Soporte en el repo |
| :--- | :--- | :--- | :--- | :--- |
| **Streaming Broker (Event Bus)** | Amazon MSK (Managed Streaming for Apache Kafka, `SASL_SSL`/IAM) | Azure Event Hubs (endpoint Kafka `SASL_SSL` en puerto `9093`) | Managed Service for Apache Kafka (o Pub/Sub + Dataflow) | **Nativo** (`confluent-kafka` + `flink/fraud_detection_job.sql`) |
| **Motor Stateful & CEP** | Amazon Managed Service for Apache Flink / Flink on EKS | Apache Flink en AKS (Flink Kubernetes Operator) / HDInsight on AKS | Apache Flink en GKE / Dataproc / Dataflow | **Nativo** (`flink/pyflink_job.py`, `Containerfile.flink`) |
| **Ledger Histórico & Checkpoints RocksDB** | Amazon S3 (Delta Lake `transactions_hist` + checkpoints S3A) | Azure ADLS Gen2 (`abfss://` Delta Lake + checkpoints) | Google Cloud Storage (`gs://` Delta Lake + checkpoints) | **Nativo local / Portátil cloud** (`DELTA_LEDGER_DIR`) |
| **Warehouse Serving & BI** | Amazon Redshift Provisioned / Serverless (`sql/03_redshift_ddl.sql`) | Azure Synapse Analytics / Microsoft Fabric / Azure Databricks SQL | Google BigQuery (`sql/01_bigquery_redshift_ddl.sql` + Looker Studio) | **Nativo** en AWS Redshift y GCP BigQuery · **Portátil** en Azure |
| **IAM, OIDC, KMS & Secretos (PCI-DSS)** | IAM Roles / EKS IRSA + AWS KMS + Secrets Manager | Entra ID Managed Identity / Workload Identity + Azure Key Vault | Workload Identity Federation / ADC + Cloud KMS + Secret Manager | **Nativo** (cero PANs reales, credenciales solo vía entorno) |
| **IaC & Observabilidad** | Terraform `hashicorp/aws` / EKS + CloudWatch + Prometheus/Grafana | Terraform `hashicorp/azurerm` / AKS + Azure Monitor + Prometheus | Terraform `hashicorp/google` / GKE + Cloud Monitoring + Cloud Trace | **Portátil** + `dashboards/fintech_fraud_dashboard.json` |

### Stack local Kafka KRaft + Apache Flink (Podman / Docker Compose)

```powershell
# Levanta Kafka KRaft + Flink JobManager/TaskManager en 127.0.0.1 (no-new-privileges, cap_drop ALL)
.\scripts\deploy_fintech.ps1 -Target local-compose -ContainerCli podman
```
Flink Web UI queda acotada a `http://127.0.0.1:8081` y Kafka a `127.0.0.1:9092`. Para despliegue en nube, instalar `pip install -e ".[cloud]"` (o `.[kafka,bigquery,redshift,flink]`).

### Integración en AWS

**Nativo en el repo:** Conector Redshift (`psycopg[binary]`, `--warehouse redshift`), DDL/BI dedicados (`sql/03_redshift_ddl.sql`, `sql/04_redshift_analytics_bi.sql`), script `deploy_fintech.ps1 -Target redshift-ddl` y conector Kafka compatible con **Amazon MSK**.

1. **Autenticación federada y recuperación de secreto Redshift desde AWS Secrets Manager:**
   ```powershell
   aws sso login --profile fintech-prod
   $env:AWS_PROFILE = "fintech-prod"
   $env:AWS_REGION = "us-east-1"
   aws sts get-caller-identity   # Verificar <AWS_ACCOUNT_ID>

   # Crear bucket S3 para checkpoints RocksDB y ledger Delta (cifrado KMS)
   aws s3api create-bucket --bucket "fintech-delta-checkpoints-<AWS_ACCOUNT_ID>" --region $env:AWS_REGION
   aws s3api put-public-access-block --bucket "fintech-delta-checkpoints-<AWS_ACCOUNT_ID>" `
     --public-access-block-configuration BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

   # Obtener contraseña de Redshift en memoria desde Secrets Manager (sin guardarla en disco/Git)
   $env:PGPASSWORD = aws secretsmanager get-secret-value --secret-id "fintech/prod/redshift-etl" --query SecretString --output text
   $env:REDSHIFT_PASSWORD = $env:PGPASSWORD
   ```
2. **Aplicar DDL productivo en Amazon Redshift (TLS `require` obligatorio):**
   ```powershell
   .\scripts\deploy_fintech.ps1 -Target redshift-ddl `
     -RedshiftHost "<cluster>.<region>.redshift.amazonaws.com" `
     -RedshiftPort 5439 `
     -RedshiftDb fintech `
     -RedshiftUser fintech_etl `
     -RedshiftSchema fintech_realtime
   ```
3. **Conectar a Amazon MSK (`SASL_SSL`) y ejecutar pipeline / Flink:**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:WAREHOUSE_MODE = "redshift"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<msk-broker-1>:9096,<msk-broker-2>:9096"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "SCRAM-SHA-512"
   $env:KAFKA_SASL_USERNAME = "<msk-scram-user>"
   $env:KAFKA_SASL_PASSWORD = aws secretsmanager get-secret-value --secret-id "fintech/prod/msk-scram" --query SecretString --output text
   $env:REDSHIFT_HOST = "<cluster>.<region>.redshift.amazonaws.com"
   $env:REDSHIFT_USER = "fintech_etl"

   # Ejecutar streaming contra MSK + Redshift
   fintech-platform --mode kafka --warehouse redshift --events 5000 --json-summary
   ```
4. **Cómputo distribuido Flink en AWS:** Empaquetar `Containerfile.flink` en Amazon ECR y desplegar `flink/pyflink_job.py` / `flink/fraud_detection_job.sql` sobre **Amazon Managed Service for Apache Flink** o **Amazon EKS** con Flink Kubernetes Operator apuntando checkpoints a `s3a://fintech-delta-checkpoints-<AWS_ACCOUNT_ID>/checkpoints/`.

### Integración en Microsoft Azure

**Nativo (broker) + Portátil (cómputo/serving):** El cliente `confluent-kafka` y los jobs `flink/fraud_detection_job.sql` / `flink/pyflink_job.py` se conectan directamente al **endpoint compatible con Kafka de Azure Event Hubs** (`SASL_SSL`, puerto `9093`); los checkpoints Delta/RocksDB corren sobre **ADLS Gen2** y el serving analítico se adapta a **Azure Synapse Analytics / Microsoft Fabric / Azure Databricks**.

1. **Autenticación Entra ID y aprovisionamiento de Event Hubs (Standard/Premium con Kafka) + ADLS Gen2:**
   ```powershell
   az login --tenant "<AZURE_TENANT_ID>"
   az account set --subscription "<AZURE_SUBSCRIPTION>"

   az group create --name rg-fintech-prod --location eastus2
   az eventhubs namespace create --name "<eh-fintech-prod>" --resource-group rg-fintech-prod --location eastus2 --sku Standard --enable-kafka true
   az eventhubs eventhub create --name fintech.transactions.raw --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 6
   az eventhubs eventhub create --name fintech.fraud.alerts --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 6
   az eventhubs eventhub create --name fintech.transactions.dlq --namespace-name "<eh-fintech-prod>" --resource-group rg-fintech-prod --partition-count 3
   ```
2. **Configurar variables Kafka-over-EventHubs desde Azure Key Vault (sin secretos en Git):**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<eh-fintech-prod>.servicebus.windows.net:9093"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"
   $env:KAFKA_SASL_MECHANISM = "PLAIN"
   $env:KAFKA_SASL_USERNAME = '$ConnectionString'
   $env:KAFKA_SASL_PASSWORD = az keyvault secret show --vault-name "<kv-fintech-prod>" --name "eh-kafka-connstr" --query value -o tsv
   ```
3. **Desplegar Apache Flink en AKS y servir en Synapse / Fabric / Azure Databricks:**
   ```powershell
   # Construir imagen Flink y subir a Azure Container Registry (ACR)
   az acr build --registry "<acr_fintech_prod>" --image fintech-flink:1.19 --file Containerfile.flink .
   az aks get-credentials --resource-group rg-fintech-prod --name aks-fintech-prod
   # Enviar flink/pyflink_job.py al cluster Flink en AKS con checkpoints en abfss://delta@<adls_account>.dfs.core.windows.net/checkpoints
   ```
   El ledger Delta Lake (`transactions_hist`) almacenado en ADLS Gen2 se consulta directamente desde **Azure Databricks SQL**, **Microsoft Fabric Lakehouse** o **Azure Synapse Serverless** reutilizando las métricas de `sql/02_fintech_analytics_bi.sql`.

### Integración en Google Cloud Platform (GCP)

**Nativo en el repo:** Conector BigQuery (`google-cloud-bigquery`, `--warehouse bigquery`), DDL/BI productivos (`sql/01_bigquery_redshift_ddl.sql`, `sql/02_fintech_analytics_bi.sql`) y script `deploy_fintech.ps1 -Target bigquery-ddl`.

1. **Autenticación federada (ADC / Workload Identity Federation) y aprovisionamiento de BigQuery + GCS:**
   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<GCP_PROJECT_ID>"

   # Bucket GCS para checkpoints RocksDB y auditoría Delta Lake (acceso público bloqueado)
   gcloud storage buckets create "gs://fintech-delta-checkpoints-<GCP_PROJECT_ID>" `
     --location=us-central1 --uniform-bucket-level-access --public-access-prevention

   # Aplicar DDL particionado y clusterizado en BigQuery
   .\scripts\deploy_fintech.ps1 -Target bigquery-ddl `
     -GcpProjectId "<GCP_PROJECT_ID>" `
     -BqLocation US `
     -BqDataset fintech_realtime
   ```
2. **Conectar a Managed Service for Apache Kafka (GCP) y cargar en BigQuery:**
   ```powershell
   $env:STREAM_MODE = "kafka"
   $env:WAREHOUSE_MODE = "bigquery"
   $env:BQ_PROJECT_ID = "<GCP_PROJECT_ID>"
   $env:BQ_DATASET = "fintech_realtime"
   $env:BQ_LOCATION = "US"
   $env:KAFKA_BOOTSTRAP_SERVERS = "<gcp-managed-kafka-bootstrap>:9092"
   $env:KAFKA_SECURITY_PROTOCOL = "SASL_SSL"

   fintech-platform --mode kafka --warehouse bigquery --events 5000 --json-summary
   ```
3. **Cómputo distribuido Flink en GKE / Dataproc y BI:** Subir `Containerfile.flink` a **Artifact Registry**, ejecutar `flink/pyflink_job.py` sobre **GKE** (Flink Kubernetes Operator) o **Dataproc** con checkpoints en `gs://fintech-delta-checkpoints-<GCP_PROJECT_ID>/checkpoints/`, y conectar **Looker Studio** a las vistas de `sql/02_fintech_analytics_bi.sql` + `dashboards/fintech_fraud_dashboard.json`.

> **Política *fail-closed* de cómputo distribuido:** Invocar `fintech-platform --engine-runtime flink_cluster` rechaza la simulación Python local para obligar a enviar `flink/pyflink_job.py` a un cluster Apache Flink real. Consultar garantías `EXACTLY_ONCE` y reprocesamiento en [docs/GUARANTEES_AND_REPROCESSING.md](docs/GUARANTEES_AND_REPROCESSING.md).

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
