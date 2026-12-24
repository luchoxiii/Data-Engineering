# Proyectos Senior — Portafolio de Data Engineering (`11`–`15`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **5 plataformas empresariales (Nivel Senior)** de Ingeniería de Datos diseñadas con arquitectura de producción multi-cloud, baja latencia, seguridad DevSecOps y cumplimiento regulatorio (**AWS, Azure, GCP y Databricks**): **Lakehouse Empresarial Multi-Cloud con Delta Lake + Apache Iceberg v2 (UniForm) y Terraform (`11`)**, **Plataforma Fintech en Tiempo Real con Apache Kafka + Apache Flink CEP + Delta Lake + BigQuery/Redshift (`12`)**, **Plataforma Empresarial de Gobierno y Calidad de Datos (`13`)**, **DevSecOps e Infraestructura como Código (`14`)** y **Plataforma de Datos Empresarial End-to-End (`15`)**.

Los **5 proyectos implementados (`11`–`15`)** incluyen **aceleración nativa opcional en Rust** (`portfolio_fast_core` / `orjson` con fallback portátil a Python puro), **gobernanza y cumplimiento verificados** (RBAC *Deny-by-Default*, PCI-DSS anti-PAN, enmascaramiento dinámico PII, retención y purga GDPR, auditoría WORM inmutable, Policy-as-Code y linaje), controles **OWASP Top 10 / CWE**, pruebas automatizadas estrictas (`pytest -W error`: **121 tests aprobados, 0 fallidos, 0 advertencias**) y **reproducibilidad total en Docker y Podman** mediante `Containerfile` OCI rootless (`USER appuser`, UID `10001`).

---

## Mapa arquitectónico de los 5 proyectos

```mermaid
flowchart TB
    P11["11. Multi-Cloud Lakehouse<br/>AWS S3 + Azure ADLS Gen2 + GCP GCS<br/>Delta Lake + Apache Iceberg v2 (UniForm) + Terraform + FinOps"]
    P12["12. Fintech Real-Time Platform<br/>Kafka KRaft + Apache Flink Stateful CEP + Delta Ledger<br/>BigQuery / Redshift + PCI-DSS Anti-PAN + Replay"]
    P13["13. Enterprise Data Governance<br/>Catálogo + Glosario + Great Expectations + Linaje DAG<br/>RBAC/ABAC + Purga GDPR + Unity Catalog / Purview / Dataplex"]
    P14["14. DevSecOps & GitOps IaC<br/>Terraform Multi-Env (dev/staging/prod) + Kubernetes Restricted<br/>GitHub Actions OIDC/Trivy + Policy-as-Code + Drift + Rollback WORM"]
    P15["15. Enterprise Data Platform End-to-End<br/>Batch + Streaming (Kafka/Airflow/dbt) + Medallion Parquet Atómico<br/>RBAC Deny-by-Default + Luhn Anti-PAN + SLO/FinOps + Terraform"]

    P11 --> P12 --> P13 --> P14 --> P15
```

---

## Resumen comparativo: qué hace cada proyecto, qué arquitectura usa y por qué

| # | Proyecto | Estado | Qué hace | Arquitectura utilizada | Por qué se eligió esta arquitectura | Nubes / Motores soportados | Contenedor / Orquestación local |
| :-: | :--- | :---: | :--- | :--- | :--- | :--- | :--- |
| **11** | [11-multicloud-lakehouse](11-multicloud-lakehouse/README.md) | ✅ Implementado | Unifica ingesta multi-cloud (AWS S3, Azure ADLS Gen2, GCP GCS) en capas Bronze/Silver/Gold con deduplicación cross-cloud, Time Travel, catálogo federado RBAC, estimador FinOps y módulos Terraform IaC. | **Multi-Cloud Medallion Lakehouse + Open Table Formats UniForm** (Parquet único + metadatos Delta Lake y Apache Iceberg v2 en paralelo). | Evita el *vendor lock-in* y los costos de duplicación/egress multi-cloud: escribe Parquet Snappy una sola vez exponiendo metadatos abiertos Delta + Iceberg v2 gobernados por un catálogo federado central. | **AWS (S3 + KMS + IAM)**, **Azure (ADLS Gen2 HNS + Entra ID)**, **GCP (GCS + SA)** + motor local PyArrow/SQLite WAL + **Terraform** | `Containerfile` (**Docker** y **Podman**) |
| **12** | [12-fintech-realtime-platform](12-fintech-realtime-platform/README.md) | ✅ Implementado | Procesa transacciones financieras tokenizadas en tiempo real con detección stateful antifraude (4 reglas + CEP), watermarks, DLQ PCI-safe, ledger histórico Delta Lake, reprocesamiento idempotente y serving analítico. | **Arquitectura Kappa Event-Driven Stateful** (Kafka KRaft → Flink CEP / RocksDB `EXACTLY_ONCE` → Delta Lake Ledger + BigQuery / Redshift Serving). | Exige latencia sub-milisegundo en scoring antifraude (`p95 ~0.15 ms` en motor local, `EXACTLY_ONCE` en Flink) manteniendo auditoría histórica inmutable en Delta Lake para re-ejecutar nuevas reglas sin duplicar alertas ni transacciones. | **Apache Kafka 3.8 KRaft**, **Apache Flink 1.19 (SQL + PyFlink)**, **GCP BigQuery**, **AWS Redshift** + motor local WAL/Delta | `Containerfile` + `compose.yaml` Kafka KRaft + Flink (**Docker** y **Podman**) |
| **13** | [13-enterprise-data-governance](13-enterprise-data-governance/README.md) | ✅ Implementado | Centraliza inventario de datasets, glosario de negocio, suites **Great Expectations**, linaje dataset/columna, control de acceso **RBAC/ABAC** con enmascaramiento dinámico, auditoría inmutable y purga **GDPR**. | **Data Governance Control Plane & Policy-as-Code** (Metadatos declarativos YAML + motor DQ + RBAC *Deny-by-Default* + blueprints Unity Catalog / Purview / Dataplex). | Convierte el gobierno en código versionado, verificable en CI/CD y portable entre nubes, asegurando cumplimiento auditable (GDPR/SOX) y prevención activa de fugas PII antes de que los datos lleguen a consumo BI. | **Databricks Unity Catalog**, **Microsoft Purview (Azure)**, **GCP Dataplex AutoDQ**, **dbt** + motor local SQLite WAL | `Containerfile` (**Docker** y **Podman**) |
| **14** | [14-devsecops-iac](14-devsecops-iac/README.md) | ✅ Implementado | Automatiza el aprovisionamiento seguro multi-ambiente (`dev`, `staging`, `prod`) con módulos **Terraform** (KMS/S3/DynamoDB lock), **Kubernetes** `restricted`, GitHub Actions OIDC+Trivy, motor Policy-as-Code, detector de drift SHA-256, rollback y auditoría WORM. | **GitOps + Shift-Left DevSecOps Multi-Ambiente** (Policy-as-Code + Gate de aprobación `prod` + Drift/Rollback SHA-256 + SQLite WORM). | Elimina *configuration drift* y despliegues inseguros desde el PR (*shift-left*), bloquea `0.0.0.0/0`, `:latest`, pods root y secretos antes de `apply`, y garantiza reversión determinística por snapshot. | **Terraform**, **Kubernetes**, **GitHub Actions (OIDC/Trivy)**, **AWS / Azure / GCP** + motor Policy-as-Code local | `Containerfile` + manifiestos **Kubernetes / Kustomize** (**Docker** y **Podman**) |
| **15** | [15-enterprise-data-platform](15-enterprise-data-platform/README.md) | ✅ Implementado | Consolida ingesta unificada Batch + Streaming con watermarks UTC y DLQ, Lakehouse Medallion sobre Parquet atómico con *readback*, dbt 1.11+, Airflow, Terraform, RBAC *Deny-by-Default*, Luhn anti-PAN, observabilidad SLO y FinOps. | **Plataforma Empresarial Unificada Medallion (Batch + Streaming + DataOps + RBAC + SLO/FinOps + IaC)**. | Integra todos los patrones críticos de producción en una plataforma de referencia con reconciliación financiera exacta (`Silver == Gold`), segregación de divisas, auditoría WORM y control de costos FinOps. | **AWS (S3/KMS/IAM/Terraform)**, **Apache Kafka 3.8 KRaft**, **Apache Airflow**, **dbt 1.11+**, **PostgreSQL 16**, **PyArrow** | `Containerfile` + `compose.yaml` Postgres 16 + Kafka KRaft (**Docker** y **Podman**) |

---

## Detalle técnico por proyecto

### 11. Lakehouse Empresarial Multi-Cloud ([ES](11-multicloud-lakehouse/README.md) | [EN](11-multicloud-lakehouse/README.en.md))
- **Objetivo:** Ingerir datos heterogéneos (CSV y JSON/JSONL) desde **AWS S3**, **Azure ADLS Gen2** y **GCP GCS** en un Lakehouse unificado (`bronze.orders_raw` → `silver.orders_unified` → `gold.executive_cloud_kpis`) con formatos abiertos interoperables (**Delta Lake + Apache Iceberg v2** sobre un único Parquet) y cero duplicación física.
- **Capacidades cloud, IaC y gobernanza destacadas:**
  - `EXECUTION_MODE=cloud` real con descarga y sincronización hacia **AWS S3 (`boto3`)**, **Azure ADLS Gen2 (`DataLakeServiceClient` + `DefaultAzureCredential`)** y **GCP GCS (`google-cloud-storage`)**, con *fail-fast* explícito si faltan SDKs.
  - **4 módulos Terraform endurecidos:** AWS S3 con SSE-KMS, permisos `kms:Decrypt`/`kms:GenerateDataKey*` acotados y política obligatoria TLS (`aws:SecureTransport`); Azure ADLS Gen2 con HNS, TLS 1.2, `shared_access_key_enabled = false`, `storage_use_azuread = true` y Managed Identity; GCP GCS con Uniform Bucket-Level Access y prevención pública; módulo `governance_catalog` con external locations y RBAC.
  - Log Delta contiguo desde versión `0` compatible con lectores estándar, Iceberg v2 con `partition-specs` validados, catálogo federado SQLite con `WAL` + `busy_timeout=10s`, RBAC *Deny-by-Default* y modelo **FinOps** comparativo de egress multi-cloud.
- **CLI principal:** `multicloud-lakehouse` (`--validate-multicloud`, `--finops-report`, `--format-matrix`, `--format both`, `--mode local|cloud`, `--json-summary`).

### 12. Plataforma Fintech en Tiempo Real ([ES](12-fintech-realtime-platform/README.md) | [EN](12-fintech-realtime-platform/README.en.md))
- **Objetivo:** Detectar fraude financiero en tiempo real sobre transacciones sintéticas tokenizadas aplicando 4 reglas stateful (`HIGH_AMOUNT_ANOMALY`, `CARD_VELOCITY_BURST`, `IMPOSSIBLE_TRAVEL`, `HIGH_RISK_MCC_SPIKE`), watermarks por partición, `allowed_lateness`, DLQ redactada y ledger histórico Delta Lake reprocesable.
- **Capacidades cloud, streaming y PCI-DSS destacadas:**
  - Adaptador real **`ConfluentKafkaBroker`** (`acks=all`, `enable.idempotence=True`, SASL/TLS, verificación de entregas en `flush()`) y serving real hacia **GCP BigQuery** (`insert_rows_json` con `row_ids`) y **Amazon Redshift** (`psycopg` TLS `sslmode=require`), además de motor local SQLite WAL.
  - `compose.yaml` endurecido con **Apache Kafka 3.8.1 KRaft** de **doble listener** (`127.0.0.1:9092` para host + `kafka:29092` interno para Flink) y **Apache Flink 1.19** con RocksDB y checkpointing `EXACTLY_ONCE`.
  - `flink/fraud_detection_job.sql` con vista `v_transactions_usd` (conversión FX a USD), ventanas `HOP`, CEP `MATCH_RECOGNIZE` y las 4 reglas unificadas; `reprocess_from_delta_ledger` sincroniza atómicamente `transactions_ledger` y `fraud_alerts`.
  - Cumplimiento **PCI-DSS**: bloqueo Luhn de PANs reales en payload/notas, tokenización `SHA-256` (acelerada en Rust) y redacción automática en DLQ.
- **CLI principal:** `fintech-platform` (`--validate-fintech`, `--events 5000`, `--load-test`, `--reprocess`, `--mode memory|kafka`, `--warehouse sqlite|bigquery|redshift`, `--json-summary`).

### 13. Plataforma Empresarial de Gobierno y Calidad de Datos ([ES](13-enterprise-data-governance/README.md) | [EN](13-enterprise-data-governance/README.en.md))
- **Objetivo:** Operar un plano de control de gobierno de datos con inventario de activos (`owner`, `steward`, `classification`, `retention_days`, `sla_freshness_hours`), glosario de negocio, suites **Great Expectations**, grafo de linaje acíclico con mapeo de columnas, control de acceso **RBAC/ABAC** y auditoría regulatoria.
- **Capacidades cloud, cumplimiento y GDPR destacadas:**
  - **Purga GDPR real (`--purge-expired`):** protegida por RBAC estricto (`purge_expired` exclusivo para `privacy_officer`, bloqueando a `data_steward`, `data_engineer` y `bi_analyst` con registro en bitácora inmutable).
  - Bitácora `audit_access_log` **inmutable** protegida por triggers SQLite (`BEFORE UPDATE` / `BEFORE DELETE -> ABORT`), persistencia de `freshness_sla_met` en SQLite (`dq_evaluations`) y CSV, y conexión SQLite concurrente con `WAL` + `busy_timeout=10s`.
  - Blueprints listos para producción y despliegue vía `scripts/deploy_governance.ps1` (`-DryRun` o ejecución real): **Databricks Unity Catalog** (`CREATE TABLE IF NOT EXISTS` + `SET MASK` con `etl_service_principals` y `privacy_officer` + `SET TAGS` + `GRANT`), **Microsoft Purview** (Entra ID) y **GCP Dataplex AutoDQ**, más soporte `GOVERNANCE_MODE=cloud` con SDKs reales.
- **CLI principal:** `governance-platform` (`--validate-governance`, `--lineage orders_silver`, `--purge-expired crm_customers_raw --role privacy_officer`, `--json-summary`).

### 14. DevSecOps & GitOps IaC Multi-Ambiente ([ES](14-devsecops-iac/README.md) | [EN](14-devsecops-iac/README.en.md))
- **Objetivo:** Automatizar el aprovisionamiento seguro multi-ambiente (`dev`, `staging`, `prod`) con módulos **Terraform** (estado remoto S3 cifrado KMS + locking en DynamoDB), **Kubernetes** (`Pod Security restricted`, `NetworkPolicy` *default-deny*, overlays Kustomize), workflow **GitHub Actions** (OIDC, Trivy, `terraform validate`, aprobación manual `prod`), escáner **Policy-as-Code** (`TF-001..004`, `K8S-001..003`, `CI-001`, `SEC-001`), detector de **drift** SHA-256, planes de **rollback** determinísticos y bitácora **WORM** SQLite WAL.
- **CLI principal:** `devsecops-iac` (`--validate-devsecops`, `--env dev|staging|prod`, `--action plan|apply`, `--approval-ticket CHG-202601`, `--rollback-snapshot <id>`, `--json-summary`).

### 15. Plataforma de Datos Empresarial End-to-End ([ES](15-enterprise-data-platform/README.md) | [EN](15-enterprise-data-platform/README.en.md))
- **Objetivo:** Integrar en un *capstone* completo ingesta **Batch + Streaming** con watermark UTC, tolerancia a eventos tardíos y **DLQ**, Lakehouse **Medallion** (`Bronze → Silver → Gold`) con escritura **Parquet atómica + verificación readback**, modelado **dbt 1.11+** (`env_var()`, `data_tests:`), orquestación **Airflow**, IaC **Terraform** KMS/TLS, **RBAC *Deny-by-Default*** (rol mínimo `analyst`), bloqueo **Luhn anti-PAN**, observabilidad **SLO/SLA** (`p50`/`p95`/`p99`), estimación **FinOps** y bitácora **WORM**.
- **CLI principal:** `enterprise-platform` (`--validate-platform`, `--batch-rows 120`, `--stream-events 80`, `--role analyst|engineer|admin`, `--finops-report`, `--json-summary`).

---

## Matriz de compatibilidad multi-cloud

| Proyecto | AWS | Databricks | Azure | GCP | Ejecución local sin costo |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **11-multicloud-lakehouse** | S3 + KMS + IAM + Terraform | Unity Catalog / Delta UniForm | ADLS Gen2 (HNS) + Entra ID + Terraform | GCS + SA + Terraform | PyArrow + Delta/Iceberg v2 + SQLite WAL |
| **12-fintech-realtime-platform** | Redshift + Kafka/MSK | Delta Lake Ledger | — | BigQuery + DDL/BI | Kafka KRaft + Flink Compose / Motor local WAL |
| **13-enterprise-data-governance** | — | Unity Catalog (`SET MASK` + RBAC) | Microsoft Purview (Entra ID) | GCP Dataplex AutoDQ | Catálogo/DQ/RBAC/GDPR local SQLite WAL |
| **14-devsecops-iac** | EKS + S3 State + DynamoDB Lock + KMS + IAM | — | AKS + Key Vault + Entra ID | GKE + Secret Manager + IAM | Policy-as-Code + Drift/Rollback WORM + Docker/Podman |
| **15-enterprise-data-platform** | S3 + KMS + IAM + MWAA + Terraform | Lakehouse Medallion Parquet | ADLS Gen2 + AKS + Purview | GCS + Dataflow + BigQuery + Composer | Batch+Stream + PyArrow Parquet + SQLite WAL + Compose |

---

## Reproducibilidad con Docker y Podman

Todos los proyectos Senior implementados incluyen un **`Containerfile` estándar OCI** basado en imágenes totalmente calificadas (`docker.io/...`), compatible sin modificaciones con **Docker** y **Podman**, ejecutándose como usuario **no-root (`appuser`, UID `10001`)**. Además:
- `12-fintech-realtime-platform` incluye `compose.yaml` endurecido con **Apache Kafka 3.8.1 KRaft** (doble listener host/interno) + **Apache Flink 1.19** (`127.0.0.1`, `cap_drop: ALL`, `no-new-privileges:true`, RocksDB `EXACTLY_ONCE`).
- Todos los proyectos detectan automáticamente la aceleración nativa en Rust (`portfolio_fast_core` y `orjson`) y realizan fallback transparente a Python puro en cualquier contenedor Linux/ARM sin dependencias nativas.

### Comandos equivalentes (Docker vs Podman)

Desde la carpeta de cualquiera de los proyectos implementados (`11-multicloud-lakehouse` a `15-enterprise-data-platform`):

```bash
# 1. Preparar variables de entorno locales (nunca commitear .env)
cp .env.example .env

# 2. Construir imagen OCI (idéntico en Docker y Podman)
docker build -t <nombre-proyecto>:latest -f Containerfile .
# o con Podman:
podman build -t <nombre-proyecto>:latest -f Containerfile .

# 3. Levantar stack Kafka + Flink en el proyecto 12
docker compose up -d
# o con Podman:
podman compose up -d
```

### Ejemplos rápidos de ejecución en contenedor

| Proyecto | Comando con Docker | Comando con Podman |
| :--- | :--- | :--- |
| **11-multicloud-lakehouse** | `docker run --rm --env-file .env multicloud-lakehouse:latest --validate-multicloud` | `podman run --rm --env-file .env multicloud-lakehouse:latest --validate-multicloud` |
| **12-fintech-realtime-platform** | `docker run --rm --env-file .env fintech-platform:latest --validate-fintech` | `podman run --rm --env-file .env fintech-platform:latest --validate-fintech` |
| **13-enterprise-data-governance** | `docker run --rm --env-file .env governance-platform:latest --validate-governance` | `podman run --rm --env-file .env governance-platform:latest --validate-governance` |
| **14-devsecops-iac** | `docker run --rm --env-file .env devsecops-iac:latest --validate-devsecops --json-summary` | `podman run --rm --env-file .env devsecops-iac:latest --validate-devsecops --json-summary` |
| **15-enterprise-data-platform** | `docker run --rm --env-file .env enterprise-platform:latest --validate-platform --json-summary` | `podman run --rm --env-file .env enterprise-platform:latest --validate-platform --json-summary` |

---

## Gobernanza de datos y controles de seguridad OWASP / PCI-DSS / GDPR verificados

- **RBAC / ABAC *Deny-by-Default* (OWASP A01):** catálogo federado con auditoría `ALLOW`/`DENY` (`11`) y motor de políticas con matriz YAML y bitácora inmutable bloqueada por triggers contra `UPDATE`/`DELETE` (`13`).
- **Protección PII, PCI-DSS y GDPR (OWASP A02):** cero PII en texto plano en Bronze/Silver/Gold/cuarentena (`11`), detección Luhn anti-PAN + redacción DLQ + tokenización SHA-256 (`12`), enmascaramiento dinámico por rol en Python y Unity Catalog (`privacy_officer` + `etl_service_principals`) y purga de retención GDPR auditable (`13`).
- **Seguridad OWASP Top 10 / CWE:**
  - `A01 / CWE-22`: contención estricta de rutas (`is_relative_to`) anti-Path Traversal en Delta/Iceberg, staging cloud, cuarentena y reportes.
  - `A02 / CWE-798 / CWE-319`: cero credenciales cloud ni PANs reales en el repositorio; cifrado KMS + TLS obligatorio en AWS S3, Azure ADLS (`shared_access_key_enabled = false`, `TLS1_2`), Redshift (`sslmode=require`) y GCP GCS (`uniform_bucket_level_access`).
  - `A03 / CWE-78 / CWE-89 / CWE-1236`: SQL parametrizado + allowlist de identificadores, `[ValidatePattern]` en todos los scripts `.ps1` y neutralización anti-CSV Formula Injection (acelerada en Rust).
  - `A04 / CWE-400 / CWE-674`: límites `MAX_INPUT_FILE_MB` / `MAX_EVENT_BYTES`, rechazo de encabezados/claves JSON duplicadas y protección contra JSON profundamente anidado.
  - `A05 / CWE-250`: contenedores rootless (`USER appuser`) y servicios Compose restringidos a `127.0.0.1` con `cap_drop: ALL` y `no-new-privileges:true`.

---

## Verificación de calidad y resultados de pruebas

| Proyecto | Estado | Tests (`pytest -W error`) | Validación estática / Gobernanza | SAST & Compliance |
| :--- | :---: | :---: | :--- | :---: |
| **11-multicloud-lakehouse** | ✅ Implementado | **25 passed** | `multicloud-lakehouse --validate-multicloud` OK (11 controles, 4 módulos Terraform) | 0 hallazgos |
| **12-fintech-realtime-platform** | ✅ Implementado | **34 passed** | `fintech-platform --validate-fintech` OK (11 controles, Flink/Kafka/PCI-DSS) | 0 hallazgos |
| **13-enterprise-data-governance** | ✅ Implementado | **21 passed** | `governance-platform --validate-governance` OK (13 controles, UC/Purview/Dataplex/GDPR) | 0 hallazgos |
| **14-devsecops-iac** | ✅ Implementado | **23 passed** | `devsecops-iac --validate-devsecops` OK (12 controles, Terraform/K8s/OIDC/WORM) | 0 hallazgos |
| **15-enterprise-data-platform** | ✅ Implementado | **18 passed** | `enterprise-platform --validate-platform` OK (7 controles, Terraform/Airflow/dbt/Compose/WORM) | 0 hallazgos |
| **Total Senior verificado (`11`–`15`)** | **5/5 activos** | **121 passed, 0 failed** | **5/5 scripts `.ps1` válidos por AST PowerShell** | **0 hallazgos** |

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Todos los proyectos de este directorio están publicados bajo la autoría, supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de la licencia oficial.
