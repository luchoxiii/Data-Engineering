# 12. Plataforma Fintech en Tiempo Real (Kafka + Apache Flink + Delta Lake + BigQuery/Redshift)

> **Idioma / Language:** **Español** | [English](README.en.md)

Plataforma **Nivel Senior** de procesamiento de transacciones financieras sintéticas en tiempo real con detección de fraude **stateful** (ventanas deslizantes + CEP de viaje imposible + anomalías de monto y categoría de alto riesgo), auditoría histórica inmutable en **Delta Lake**, serving analítico en **BigQuery/Redshift**, cumplimiento **PCI-DSS** (cero PANs reales, tokens `SHA-256`) y pruebas de carga con medición de latencia `p50/p95/p99`, throughput y precisión/recall de reglas.

---

## Tipo de arquitectura

**Plataforma Fintech Event-Driven Stateful (Apache Kafka + Apache Flink CEP/Sliding Windows + Delta Lake Auditoría Inmutable + BigQuery/Redshift Serving + Motor de Alertas Antifraude)**

```text
Transacciones Sintéticas (PCI-Tokenized)
        │
        ▼  (particionado CRC32 por account_id)
  Apache Kafka (`fintech.transactions.raw`)
        │
        ▼  (Watermarks por partición + Deduplicación tx_id + Estado por cuenta)
  Apache Flink Stateful Engine
   ├──▶ Reglas antifraude (Velocity 60s · Impossible Travel 180s · High Amount · Risk MCC)
   │        └──▶ Kafka Alerts (`fintech.fraud.alerts`) + BI Dashboard
   ├──▶ Delta Lake (`transactions_hist` + `_delta_log/*.json` -> Re-procesamiento idempotente)
   ├──▶ BigQuery / Redshift (`fintech_transactions_hist` + `fintech_fraud_alerts`)
   └──▶ DLQ (`fintech.transactions.dlq` + CSV redactado PCI y sanitizado CWE-1236)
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

## Despliegue y carga en la nube

### 1. Stack local Kafka KRaft + Apache Flink (Podman / Docker Compose)
```powershell
.\scripts\deploy_fintech.ps1 -Target local-compose -ContainerCli podman
```
Flink Web UI disponible únicamente en `http://127.0.0.1:8081` y Kafka en `127.0.0.1:9092`.

### 2. Provisionamiento BigQuery / Redshift y ejecución cloud
```powershell
# BigQuery (GCP ADC)
gcloud auth login
.\scripts\deploy_fintech.ps1 -Target bigquery-ddl -GcpProjectId enterprise-fintech-prod -BqLocation US

# Amazon Redshift (TLS require, PGPASSWORD en entorno)
.\scripts\deploy_fintech.ps1 -Target redshift-ddl -RedshiftHost <cluster>.redshift.amazonaws.com -RedshiftUser fintech_etl
```
Para conectar a Kafka + BigQuery/Redshift reales, instalar `pip install -e ".[cloud]"` (o `.[kafka,bigquery,redshift,flink]`), configurar variables en `.env` (sin secretos en Git) y ejecutar `fintech-platform --mode kafka --warehouse bigquery` o `--warehouse redshift`, o enviar `flink/pyflink_job.py` al cluster Flink.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
