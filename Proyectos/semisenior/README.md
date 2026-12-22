# Proyectos Semi-Senior — Portafolio de Data Engineering (`06`–`10`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **5 proyectos intermedios/avanzados (Nivel Semi-Senior)** de Ingeniería de Datos diseñados con arquitectura de producción multi-cloud (**Databricks, AWS, Azure y GCP**): **Lakehouse Medallion con Delta Lake y Unity Catalog**, **Modern Data Stack en BigQuery + dbt + Looker Studio**, **Procesamiento Distribuido con Apache Spark / PySpark**, **Streaming Event-Driven con Kafka + GCP Pub/Sub + Dataflow (Apache Beam)** y **Orquestación DataOps con Apache Airflow + dbt + CI/CD**.

Todos los proyectos cuentan con **gobernanza de datos verificada** (enmascaramiento PII, RBAC mínimo privilegio, retención/GDPR, etiquetado FinOps, cuarentena/DLQ trazable), controles de seguridad **OWASP Top 10 / CWE**, pruebas automatizadas estrictas (`pytest -W error`: **120 tests aprobados, 0 fallidos, 0 advertencias**) y **reproducibilidad total en Docker y Podman** mediante `Containerfile` OCI rootless (`USER appuser`, UID `10001`).

---

## Mapa arquitectónico de los 5 proyectos

```mermaid
flowchart TB
    P6["06. Databricks Lakehouse<br/>Medallion Bronze/Silver/Gold + Delta ACID + Unity Catalog"]
    P7["07. BigQuery Warehouse<br/>Modern Data Stack ELT (GCS + BigQuery + dbt Incremental + Looker Studio)"]
    P8["08. Spark Processing<br/>Cómputo Distribuido PySpark (Skew/Salting + Broadcast + AQE + EMR/Databricks)"]
    P9["09. Kafka & GCP Streaming<br/>Arquitectura Kappa Event-Driven (Kafka/PubSub + Dataflow Beam + BigQuery + DLQ)"]
    P10["10. DataOps Orchestration<br/>Airflow DAGs + dbt + PostgreSQL/Cloud SQL/RDS + Cloud Composer/MWAA + CI/CD"]

    P6 --> P7 --> P8 --> P9 --> P10
```

---

## Resumen comparativo: qué hace cada proyecto, qué arquitectura usa y por qué

| # | Proyecto | Qué hace | Arquitectura utilizada | Por qué se eligió esta arquitectura | Nubes / Motores soportados | Contenedor / Orquestación local |
| :-: | :--- | :--- | :--- | :--- | :--- | :--- |
| **06** | [06-databricks-lakehouse](06-databricks-lakehouse/README.md) | Implementa un Lakehouse Medallion real con Delta Lake (`Bronze → Silver ACID MERGE → Gold`), Time Travel, compactación `OPTIMIZE Z-ORDER`, Unity Catalog y Databricks Asset Bundles (DAB). | **Lakehouse Medallion (3 capas)** + **Delta ACID MERGE** + **Gobernanza centralizada Unity Catalog**. | Combina almacenamiento económico de Data Lake con transacciones ACID, Time Travel y evolución controlada; separa datos crudos inmutables de tablas limpias seudonimizadas y marts BI libres de PII. | **Azure Databricks (ADLS Gen2)**, **AWS Databricks (S3)**, **GCP Databricks (GCS)** + motor local `delta-rs` | `Containerfile` (**Docker** y **Podman**) |
| **07** | [07-bigquery-warehouse](07-bigquery-warehouse/README.md) | Construye un Data Warehouse analítico en BigQuery con **dbt** (`staging → intermediate → marts` incrementales `MERGE` particionados/clusterizados), tests de reconciliación y capa BI para Looker Studio. | **Modern Data Stack ELT Dimensional** (GCS → BigQuery Raw → dbt Staging/Intermediate/Marts → Looker Studio). | Aprovecha la elasticidad serverless de BigQuery empujando transformaciones SQL versionadas a dbt, reduciendo costos con particionado diario + clustering y validando linaje, contratos y reconciliación financiera automáticamente. | **GCP (BigQuery + Cloud Storage + Looker Studio)** + motor analítico local SQLite/Parquet sin costo | `Containerfile` (**Docker** y **Podman**) |
| **08** | [08-spark-processing](08-spark-processing/README.md) | Procesa fuentes multi-formato (CSV, JSONL, Parquet) con **Apache Spark / PySpark**, diagnostica y mitiga **data skew** (Salting + AQE `skewJoin`), optimiza con `F.broadcast`, ventanas calendario 7d y exporta Parquet Hive particionado. | **Procesamiento Distribuido Batch (Apache Spark / PySpark)** + **AQE + Salting + Broadcast Join + Cuarentena Parquet**. | Resuelve cuellos de botella de volumen y claves calientes (skew) que saturan motores monolíticos, logrando reducciones drásticas de latencia y balanceo de particiones mediante planes físicos auditables (`.explain`). | **AWS EMR (S3/s3a)**, **Azure Databricks (ADLS/abfss)**, **GCP Dataproc (GCS)** + motor local + `Containerfile.spark` | `Containerfile` + `Containerfile.spark` (**Docker** y **Podman**) |
| **09** | [09-kafka-gcp-streaming](09-kafka-gcp-streaming/README.md) | Ingiere y procesa eventos de pedidos en tiempo real con validación estricta JSON Schema, enrutamiento a **DLQ** con PII redactada, reintentos, deduplicación, watermarks, *allowed lateness*, ventanas tumbling de 1 min y alertas operativas. | **Streaming Event-Driven (Arquitectura Kappa)** — Kafka KRaft / GCP Pub/Sub → Apache Beam / Dataflow → BigQuery + DLQ. | Garantiza baja latencia (sub-segundo en local, near-real-time en Dataflow) con semántica tolerante a eventos tardíos y duplicados (*at-least-once* + vista canónica deduplicada), aislando eventos corruptos en DLQ sin detener el flujo. | **GCP (Pub/Sub + Dataflow / Beam + BigQuery)** + **Apache Kafka 3.8 KRaft** + broker local en memoria | `Containerfile` + `docker-compose.yml` Kafka KRaft (**Docker** y **Podman**) |
| **10** | [10-dataops-orchestration](10-dataops-orchestration/README.md) | Orquesta pipelines diarios y backfills idempotentes por rango de fechas con **Apache Airflow**, **dbt**, **PostgreSQL**, puertas de calidad, retries con backoff exponencial, timeouts, alertas SLA, runbook operativo y CI/CD en GitHub Actions. | **DataOps & Orquestación Declarativa** (Airflow DAGs + TaskGroups + dbt + PostgreSQL + CI/CD Quality Gate). | Industrializa el ciclo de vida completo de un pipeline: separa orquestación, transformación SQL y calidad automatizada, habilitando reprocesos históricos reproducibles y despliegue seguro en entornos cloud administrados. | **GCP Cloud Composer + Cloud SQL**, **AWS MWAA + RDS**, **Azure Database for PostgreSQL** + stack local Compose | `Containerfile` + `compose.yaml` Airflow + PostgreSQL 16 (**Docker** y **Podman**) |

---

## Detalle técnico por proyecto

### 06. Lakehouse Medallion con Databricks y Delta Lake ([ES](06-databricks-lakehouse/README.md) | [EN](06-databricks-lakehouse/README.en.md))
- **Objetivo:** Implementar una arquitectura Lakehouse de tres capas (`bronze.orders_raw`, `silver.orders`, `silver.orders_quarantine`, `gold.daily_sales_summary`, `gold.category_performance`) con transacciones ACID, Time Travel, Z-ORDER, Unity Catalog y Databricks Asset Bundles (`databricks.yml`).
- **Capacidades cloud y gobernanza destacadas:**
  - Notebooks compatibles con **Unity Catalog Shared (`USER_ISOLATION`), Single-User y Serverless (DBR 15.4 LTS+)** usando `F.col("_metadata.file_path")` (sin `input_file_name()`), SQL nativo `MERGE INTO`/`OPTIMIZE`, normalización `s3a://` → `s3://` para AWS UC, Volumes portátiles (`/Volumes/...`) y **Auto Loader (`cloudFiles`)** opcional.
  - Casteos seguros en **ANSI Mode** (`try_cast` / `try_to_date`), guardia contra hasheo de emails ya enmascarados (`***@...`), cuarentena idempotente vía SQL `MERGE INTO` con `rejection_reason` y enmascaramiento de email.
  - Unity Catalog con `CREATE TABLE/VOLUME IF NOT EXISTS` antes de `SET MASK` (`mask_raw_email` + `mask_email_hash`), etiquetas `SET TAGS`, `delta.enableChangeDataFeed = true` y RBAC estricto (`etl_service_principals`, `privacy_officer`, `data_engineers`, `data_analysts`, `bi_service_principal`).
  - `databricks.yml` con `job_clusters` (`data_security_mode: USER_ISOLATION`) y targets dedicados por nube (`dev-azure`, `dev-aws`, `dev-gcp`, `prod-azure`, `prod-aws`, `prod-gcp`) sin hosts hardcodeados.
- **CLI principal:** `lakehouse-etl` (`--validate-governance`, `--optimize`, `--json-summary`).

### 07. Data Warehouse Avanzado en BigQuery + dbt ([ES](07-bigquery-warehouse/README.md) | [EN](07-bigquery-warehouse/README.en.md))
- **Objetivo:** Modelar un Data Warehouse dimensional en BigQuery mediante **dbt** (`stg_*`, `int_orders_enriched`, `dim_customers`, `dim_products`, `fct_orders` incremental `MERGE`, `mart_daily_kpis`, `mart_customer_ltv`) con `data_tests`, `unit_tests`, tests singulares de reconciliación y consultas optimizadas para Looker Studio.
- **Capacidades cloud y gobernanza destacadas:**
  - Scripts `setup_bigquery.ps1` / `setup_bigquery.sh` y `cleanup_bigquery.ps1` 100% idempotentes con habilitación de APIs, `--location` consistente en `bq mk` y `bq query`, espera de propagación IAM y limpieza de bindings IAM antes de borrar la Service Account.
  - Retención acotada GDPR (`default_table_expiration_days = 90` en `raw_retail`), `+labels` FinOps/gobernanza en `dbt_project.yml`, metadatos `meta` (`owner`, `data_steward`, `classification`, `pii`, `retention_days`) en `schema.yml`, y vista autorizada `vw_customer_ltv_masked` sin exposición directa de PII para BI.
  - Motor analítico local SQLite (con `WAL` + `busy_timeout`) + Parquet particionado que replica el DAG dbt sin costo GCP.
- **CLI principal:** `bq-warehouse` (`--validate-dbt`, `--show-kpis`, `--json-summary`).

### 08. Procesamiento Distribuido con Apache Spark / PySpark ([ES](08-spark-processing/README.md) | [EN](08-spark-processing/README.en.md))
- **Objetivo:** Ejecutar y medir transformaciones distribuidas sobre fuentes heterogéneas (CSV, JSONL, Parquet) demostrando mitigación de **data skew** (skew ratio reducido de **8.05x → 1.07x**), aceleración mediante **AQE + Broadcast Join + Early Aggregation** (speedup **~17x** en benchmark local), funciones de ventana y escritura Parquet Snappy particionado.
- **Capacidades cloud y gobernanza destacadas:**
  - `spark_job.py` ejecutable tanto como paquete Python como script standalone vía `spark-submit` en **AWS EMR**, **Azure Databricks** y **GCP Dataproc** (`--input-base`, `--output-base`, `--quarantine-base`).
  - Scripts `submit_emr_step.ps1` / `submit_emr_step.sh` con cifrado S3 `--sse AES256`, `spark.hadoop.fs.s3a.server-side-encryption-algorithm=AES256` y envío vía archivo JSON temporal (`--steps file://...`, libre del bug de quoting en PowerShell 5.1).
  - `databricks_job.json` con `data_security_mode: SINGLE_USER`, `spark.sql.ansi.enabled=true`, `custom_tags` y `base_parameters`; notebook parametrizado con widgets multi-cloud y `StructType` explícito.
  - Casteos ANSI-safe (`try_cast`/`try_to_date`), protección `NaN`/`Infinity`, cuarentena Parquet con `rejection_reason` y seudonimización `customer_id_sha256`.
- **CLI principal:** `spark-benchmark` (`--validate-spark`, `--rows 10000`, `--json-summary`).

### 09. Streaming en Tiempo Real: Kafka + GCP Pub/Sub + Dataflow ([ES](09-kafka-gcp-streaming/README.md) | [EN](09-kafka-gcp-streaming/README.en.md))
- **Objetivo:** Construir un pipeline event-driven con contrato estricto (`order_event.schema.json`), productor y consumidor particionados, **Dead-Letter Queue (DLQ)**, reintentos con backoff exponencial, deduplicación, watermarks por partición, *allowed lateness*, ventanas tumbling de 1 minuto y métricas de throughput/latencia (`p50`/`p95`/`p99`).
- **Capacidades cloud y gobernanza destacadas:**
  - Scripts `setup_gcp_streaming.ps1` / `setup_gcp_streaming.sh` y `cleanup_gcp_streaming.ps1` que configuran los permisos obligatorios del **Pub/Sub Service Agent** (`gcp-sa-pubsub.iam.gserviceaccount.com`) para forwarding real hacia DLQ, aprovisionan una **Service Account de mínimo privilegio** para workers Dataflow (`sa-dataflow-streaming`), soportan `-BqLocation` y regiones GCP de 2 dígitos.
  - Pipeline Apache Beam / Dataflow (`dataflow_pipeline.py`) con `DoFn` de nivel superior picklables (sin closures), `save_main_session=True`, `service_account_email`, `use_public_ips=False` y trigger `AfterWatermark(late=AfterCount(1))`.
  - Redacción automática de correos PII y tokens (`redact_pii_payload`) antes de escribir en DLQ; tablas BigQuery con `partition_expiration_days = 30` en `dlq_events`, `365` en eventos/ventanas, `labels` y vistas deduplicadas `vw_events_deduplicated` y `vw_window_metrics_latest`.
- **CLI principal:** `stream-pipeline` (`--validate-streaming`, `--events 1500`, `--json-summary`).

### 10. DataOps y Orquestación End-to-End ([ES](10-dataops-orchestration/README.md) | [EN](10-dataops-orchestration/README.en.md))
- **Objetivo:** Operar pipelines batch con prácticas DataOps maduras: DAGs modulares en **Apache Airflow** (diario con `TaskGroup` + backfill manual parametrizado), transformaciones **dbt** sobre **PostgreSQL**, validaciones de calidad automáticas, auditoría por ejecución/tarea, alertas SLA, manual operativo (`docs/OPERATIONAL_RUNBOOK.md`) y workflow CI/CD en GitHub Actions.
- **Capacidades cloud y gobernanza destacadas:**
  - Soporte real de `DB_BACKEND=postgres` vía `psycopg` compatible con **GCP Cloud SQL** (sockets Unix `/cloudsql/...`), **AWS RDS** y **Azure Database for PostgreSQL** (`sslmode`, `sslrootcert`, `lock_timeout=10000`, `statement_timeout=60000`), además de SQLite local con `WAL` + `busy_timeout`.
  - DAG diario con resolución portátil de `DBT_PROJECT_DIR` (Cloud Composer `/home/airflow/gcs/data/dbt`, AWS MWAA `/usr/local/airflow/dags/dbt`, local `/opt/airflow/dbt`), `--target-path /tmp/dbt_target` y `sla_miss_callback`; `compose.yaml` con `PYTHONPATH=/opt/airflow/src`.
  - `deploy_dataops.ps1` multi-destino (`local-compose`, `gcp-composer` y `aws-mwaa` con `--sse AES256`).
  - DDL PostgreSQL tolerante a permisos administrados (`DO $$`), `COMMENT ON TABLE`/`COLUMN`, rol RBAC de solo lectura `dataops_bi_readonly`, target dbt `prod` con TLS obligatorio (`sslmode: require`) y `meta` de gobernanza en `schema.yml`.
- **CLI principal:** `dataops-orchestrator` (`--validate-dataops`, `--date 2025-03-01`, `--start-date 2025-03-01 --end-date 2025-03-03`, `--json-summary`).

---

## Matriz de compatibilidad multi-cloud

| Proyecto | AWS | Databricks | Azure | GCP | Ejecución local sin costo |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **06-databricks-lakehouse** | Databricks AWS (`s3://` / Volumes) | Unity Catalog (`USER_ISOLATION`) + DAB + DBR 15.4+ | Azure Databricks (`abfss://` / Volumes) | Databricks GCP (`gs://` / Volumes) | `delta-rs` + PyArrow |
| **07-bigquery-warehouse** | — | — | — | GCS + BigQuery + dbt + Looker Studio | SQLite WAL + Parquet |
| **08-spark-processing** | EMR (`spark-submit` + S3 SSE) | Jobs API + UC `SINGLE_USER` | ADLS Gen2 (`abfss://`) + Databricks | Dataproc (`gs://`) | Motor distribuido local / `Containerfile.spark` |
| **09-kafka-gcp-streaming** | — | — | — | Pub/Sub (+ DLQ IAM) + Dataflow + BigQuery | Broker en memoria / Kafka 3.8 KRaft |
| **10-dataops-orchestration** | MWAA (S3 SSE) + RDS PostgreSQL | — | Azure Database for PostgreSQL | Cloud Composer + Cloud SQL (`/cloudsql/`) | Airflow Compose / SQLite WAL |

---

## Reproducibilidad con Docker y Podman

Todos los proyectos Semi-Senior incluyen un **`Containerfile` estándar OCI** compatible sin modificaciones con **Docker** y **Podman**, corriendo como usuario **no-root (`appuser`, UID `10001`)**. Además:
- `08-spark-processing` incluye `Containerfile.spark` con Apache Spark 3.5 + JDK para ejecutar PySpark real en contenedor.
- `09-kafka-gcp-streaming` incluye `docker-compose.yml` con **Apache Kafka 3.8.1 KRaft** endurecido (`127.0.0.1`, `cap_drop: ALL`, `no-new-privileges:true`).
- `10-dataops-orchestration` incluye `compose.yaml` con **Apache Airflow 2.10.4 + PostgreSQL 16.6** endurecido (`127.0.0.1`, `PYTHONPATH`, `DBT_TARGET_PATH`).

### Comandos equivalentes (Docker vs Podman)

Desde la carpeta de cualquiera de los 5 proyectos (`06-databricks-lakehouse` a `10-dataops-orchestration`):

```bash
# 1. Preparar variables de entorno locales (nunca commitear .env)
cp .env.example .env

# 2. Construir imagen OCI (idéntico en Docker y Podman)
docker build -t <nombre-proyecto>:latest -f Containerfile .
# o con Podman:
podman build -t <nombre-proyecto>:latest -f Containerfile .

# 3. Levantar dependencias locales (Kafka KRaft en 09; Airflow + PostgreSQL en 10)
docker compose up -d
# o con Podman:
podman compose up -d
```

### Ejemplos rápidos de ejecución en contenedor

| Proyecto | Comando con Docker | Comando con Podman |
| :--- | :--- | :--- |
| **06-databricks-lakehouse** | `docker run --rm --env-file .env databricks-lakehouse:latest --validate-governance` | `podman run --rm --env-file .env databricks-lakehouse:latest --validate-governance` |
| **07-bigquery-warehouse** | `docker run --rm --env-file .env bq-warehouse:latest --validate-dbt` | `podman run --rm --env-file .env bq-warehouse:latest --validate-dbt` |
| **08-spark-processing** | `docker run --rm --env-file .env spark-processing:latest --validate-spark` | `podman run --rm --env-file .env spark-processing:latest --validate-spark` |
| **09-kafka-gcp-streaming** | `docker run --rm --env-file .env kafka-streaming:latest --validate-streaming` | `podman run --rm --env-file .env kafka-streaming:latest --validate-streaming` |
| **10-dataops-orchestration** | `docker run --rm --env-file .env dataops-orchestration:latest --validate-dataops` | `podman run --rm --env-file .env dataops-orchestration:latest --validate-dataops` |

---

## Gobernanza de datos y controles de seguridad OWASP verificados

Todos los proyectos Semi-Senior incorporan controles estáticos y en tiempo de ejecución verificados por tests automatizados:

- **Protección PII y Enmascaramiento:** seudonimización determinística `SHA-256` en capas Silver/Staging/Curated (`06`, `07`, `08`, `10`), `SET MASK` dinámico activo en Unity Catalog (`06`), vista autorizada enmascarada `vw_customer_ltv_masked` en BigQuery (`07`), enmascaramiento de emails en cuarentena CSV (`06`, `07`, `10`) y redacción de PII/tokens en DLQ de streaming (`09`).
- **RBAC y Privilegios Mínimos (OWASP A01):** separación de roles/grupos en Unity Catalog (`privacy_officer`, `data_engineers`, `data_analysts`, `bi_service_principal`), IAM por dataset en BigQuery, Service Account dedicada para workers Dataflow (`roles/dataflow.worker`), IAM del Pub/Sub Service Agent para DLQ, y rol de solo lectura `dataops_bi_readonly` en PostgreSQL.
- **Retención, Linaje y Clasificación:** `SET TAGS` y `delta.enableChangeDataFeed` en Delta/Unity Catalog (`06`), `default_table_expiration_days = 90` + `+labels` + `meta` dbt en BigQuery (`07`), `partition_expiration_days` (`30d` DLQ / `365d` eventos) en streaming (`09`), y `COMMENT ON TABLE` + `meta` dbt + tablas `ops.dag_run_audit`/`ops.task_run_audit`/`ops.sla_alerts` (`10`).
- **Seguridad OWASP Top 10 / CWE:**
  - `A01 / CWE-22`: contención de rutas (`is_relative_to`) anti-Path Traversal en tablas Delta, Parquet Hive, cuarentena y staging.
  - `A02 / CWE-798 / CWE-319`: cero secretos hardcodeados (escaneo automatizado en Python, SQL, YAML, JSON, Bash y PowerShell), cifrado en reposo (`--sse AES256`) y TLS obligatorio (`sslmode=require`/`verify-full`, `oauth`/ADC).
  - `A03 / CWE-78 / CWE-89 / CWE-1236`: SQL 100% parametrizado, validación `[ValidatePattern]` en todos los scripts `.ps1`, y neutralización anti-CSV Formula Injection en todas las exportaciones de cuarentena/DLQ.
  - `A04 / CWE-400 / CWE-674`: límites de tamaño de archivo/evento (`MAX_INPUT_FILE_MB`, `MAX_EVENT_BYTES`), tope de rango en backfills (366 días) y protección contra JSON profundamente anidado.
  - `A05 / CWE-250`: contenedores rootless (`USER appuser`) y servicios Compose restringidos a `127.0.0.1` con `cap_drop: ALL` y `no-new-privileges:true`.
  - `A10 / CWE-918`: validación anti-SSRF de webhooks HTTPS en `10-dataops-orchestration`.

---

## Verificación de calidad y resultados de pruebas

| Proyecto | Tests (`pytest -W error`) | Validación estática / Gobernanza | SAST & Compliance |
| :--- | :---: | :--- | :---: |
| **06-databricks-lakehouse** | **16 passed** | `lakehouse-etl --validate-governance` OK (7 controles) | 0 hallazgos |
| **07-bigquery-warehouse** | **19 passed** | `bq-warehouse --validate-dbt` OK (DAG + gobernanza + SQL) | 0 hallazgos |
| **08-spark-processing** | **16 passed** | `spark-benchmark --validate-spark` OK (EMR + Databricks + ANSI + Parquet) | 0 hallazgos |
| **09-kafka-gcp-streaming** | **19 passed** | `stream-pipeline --validate-streaming` OK (Kafka + Pub/Sub + Beam + BQ + Rust) | 0 hallazgos |
| **10-dataops-orchestration** | **50 passed** | `dataops-orchestrator --validate-dataops` OK (12 controles) | 0 hallazgos |
| **Total Semi-Senior (`06`–`10`)** | **120 passed, 0 failed** | **6/6 scripts `.ps1` válidos por AST PowerShell** | **0 hallazgos** |

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Todos los proyectos de este directorio están publicados bajo la autoría, supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de la licencia oficial.
