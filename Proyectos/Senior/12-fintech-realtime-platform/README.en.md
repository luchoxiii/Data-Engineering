# 12. Real-Time Fintech Platform (Kafka + Apache Flink + Delta Lake + BigQuery/Redshift)

> **Idioma / Language:** [Español](README.md) | **English**

**Senior-level** real-time synthetic financial transaction processing platform featuring **stateful fraud detection** (sliding velocity windows, impossible-travel CEP, high-amount & high-risk MCC anomalies), immutable **Delta Lake** historical audit ledger, **BigQuery/Redshift** serving, **PCI-DSS** hygiene (zero real PANs, `SHA-256` tokenized cards), and load testing with `p50/p95/p99` latency, throughput, and rule precision/recall/F1 metrics.

---

## Architecture Pattern

**Stateful Event-Driven Fintech Platform (Apache Kafka + Apache Flink CEP/Sliding Windows + Delta Lake Immutable Audit Ledger + BigQuery/Redshift Serving + Real-Time Fraud Alerting)**

```text
Synthetic Transactions (PCI-Tokenized)
        │
        ▼  (CRC32 partitioned by account_id)
  Apache Kafka (`fintech.transactions.raw`)
        │
        ▼  (Per-partition Watermarks + tx_id Deduplication + Keyed Account State)
  Apache Flink Stateful Engine
   ├──▶ Fraud Rules (60s Velocity · 180s Impossible Travel · High Amount · Risk MCC)
   │        └──▶ Kafka Alerts (`fintech.fraud.alerts`) + BI Dashboard
   ├──▶ Delta Lake (`transactions_hist` + `_delta_log/*.json` -> Idempotent Replay)
   ├──▶ BigQuery / Redshift (`fintech_transactions_hist` + `fintech_fraud_alerts`)
   └──▶ DLQ (`fintech.transactions.dlq` + PCI-redacted, CWE-1236-sanitized CSV)
```

---

## Key Deliverables

- **Strict Event Contract & PCI-DSS Controls:** [schemas/transaction_event_v1.schema.json](schemas/transaction_event_v1.schema.json) (`additionalProperties: false`, synthetic `ACC-SYN-...` accounts and `TOK-...` tokens; Luhn raw-PAN detector & DLQ redaction).
- **Production Apache Flink Jobs (`flink/`):**
  - [flink/fraud_detection_job.sql](flink/fraud_detection_job.sql): Flink SQL with `WATERMARK`, 60s `HOP` sliding window, and `MATCH_RECOGNIZE` impossible-travel CEP.
  - [flink/pyflink_job.py](flink/pyflink_job.py): PyFlink Table API job with RocksDB `EXACTLY_ONCE` checkpointing and 24h state TTL.
- **Rust-Accelerated Local Stateful Engine (`src/fintech_platform/`):**
  - Accelerated with **`orjson`** (Rust SIMD JSON) and **`portfolio_fast_core`** (`crc32_partition`, `SHA-256`, `CWE-1236`), with automatic pure-Python fallback.
  - Per-partition Event-Time watermarks, pre-state `tx_id` deduplication, 4 weighted fraud rules with exact **Precision / Recall / F1**, immutable **Delta Lake** ledger, and idempotent Delta reprocessing (`--reprocess`).
- **Serving Warehouse, BI & Guarantees:** [sql/01_bigquery_redshift_ddl.sql](sql/01_bigquery_redshift_ddl.sql) (BigQuery DDL), [sql/02_fintech_analytics_bi.sql](sql/02_fintech_analytics_bi.sql) (BigQuery BI), [sql/03_redshift_ddl.sql](sql/03_redshift_ddl.sql) (Amazon Redshift Provisioned/Serverless DDL), [sql/04_redshift_analytics_bi.sql](sql/04_redshift_analytics_bi.sql) (Redshift BI), [dashboards/fintech_fraud_dashboard.json](dashboards/fintech_fraud_dashboard.json), and [docs/GUARANTEES_AND_REPROCESSING.md](docs/GUARANTEES_AND_REPROCESSING.md).
- **Hardened Stack:** [compose.yaml](compose.yaml) (dual-listener Kafka KRaft + Flink JobManager/TaskManager bound to `127.0.0.1`, `no-new-privileges`, `cap_drop: [ALL]`), [Containerfile.flink](Containerfile.flink) (Flink 1.19 + `flink-sql-connector-kafka`, `USER flink`), and rootless [Containerfile](Containerfile) (`USER appuser`).

---

## Local Reproducible Execution & Load Testing

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev,rust]"

# 1. Audit Flink SQL/PyFlink, Kafka Compose, PCI-DSS, and OWASP controls (11 checks)
fintech-platform --validate-fintech

# 2. Run 2,000-transaction real-time stream with fraud detection & Precision/Recall/F1
fintech-platform --events 2000 --json-summary

# 3. Run 10,000-transaction load test
fintech-platform --load-test --json-summary

# 4. Reprocess historical Delta Lake ledger without duplicating rows or alerts
fintech-platform --reprocess --json-summary

# 5. Run functional, load, and PCI/OWASP security test suite
pytest -q
```

---

## Cloud Deployment & Data Loading

### 1. Local Kafka KRaft + Apache Flink Stack (Podman / Docker Compose)
```powershell
.\scripts\deploy_fintech.ps1 -Target local-compose -ContainerCli podman
```
Flink Web UI binds strictly to `http://127.0.0.1:8081` and Kafka to `127.0.0.1:9092`.

### 2. BigQuery / Redshift Provisioning & Cloud Execution
```powershell
# BigQuery (GCP ADC)
gcloud auth login
.\scripts\deploy_fintech.ps1 -Target bigquery-ddl -GcpProjectId enterprise-fintech-prod -BqLocation US

# Amazon Redshift (TLS require, PGPASSWORD from environment)
.\scripts\deploy_fintech.ps1 -Target redshift-ddl -RedshiftHost <cluster>.redshift.amazonaws.com -RedshiftUser fintech_etl
```
To connect to real Kafka + BigQuery/Redshift clusters, install `pip install -e ".[cloud]"` (or `.[kafka,bigquery,redshift,flink]`), inject externalized environment variables via `.env` (never store secrets in Git), and run `fintech-platform --mode kafka --warehouse bigquery` or `--warehouse redshift`, or submit `flink/pyflink_job.py` to Apache Flink with RocksDB checkpoints backed by GCS/S3.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
