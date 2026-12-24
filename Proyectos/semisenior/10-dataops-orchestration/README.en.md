# 10. DataOps & Orchestration (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** [Español](README.md) | **English**

End-to-end data pipeline automation following **DataOps** principles: declarative orchestration with **Apache Airflow**, **dbt-postgres** transformations and quality tests, hardened **Docker/Podman Compose** deployment, **GitHub Actions** CI/CD quality gates, externalized secret management, and full observability for SLAs, retries, timeouts, and idempotent backfills.

---

## Architecture Pattern

**Declarative DAG-Driven DataOps & Orchestration (Apache Airflow + dbt ELT + GitHub Actions CI/CD + Quality Gates + Idempotent Backfill)**

```mermaid
flowchart LR
    CI["GitHub Actions CI/CD\n(compileall · --validate-dataops · OWASP pytest · Backfill Smoke)"] --> DAG["Apache Airflow DAGs\n(0 6 * * * · catchup=False · retries · SLA)"]
    DAG --> T1["extract_orders_batch"]
    T1 --> T2["validate_and_quarantine\n(SHA-256 PII · Rust CWE-1236)"]
    T2 -->|Invalid| Q["Sanitized Quarantine CSV\n(CWE-1236)"]
    T2 -->|Valid| T3["load_staging_postgres\n(delete+insert per logical_date)"]
    T3 --> T4["dbt_run_models\n(stg → int → mart_daily_sales)"]
    T4 --> T5["dbt_test_quality\n(Schema + Singular Tests)"]
    T5 --> T6["publish_ops_metrics_and_alerts\n(dag_run_audit · task_run_audit · sla_alerts)"]
```

### Why This Architecture? (Architectural Decisions & Trade-Offs)

| Architectural Decision | Alternative Rejected | Technical Rationale |
| :--- | :--- | :--- |
| **Declarative Airflow (`TaskGroup` + `catchup=False` + `retries`)** | Stateless chained cron jobs | Isolates task failures (`UPSTREAM_FAILED`), applies exponential backoff, enforces `execution_timeout`, and tracks per-run SLAs. |
| **Parameterized Backfill (`delete+insert` per `logical_date`)** | Full historical reload or non-idempotent appends | Reprocesses arbitrary date ranges (`retail_backfill_dag`) with zero duplicate sales. |
| **Automated Quality Gates (`dbt test` + PR CI/CD)** | Deploying DAGs/SQL unchecked | Blocks DAG cycles, secret leaks, `NaN`/`Inf` corruption, and business regressions before production. |
| **Local DAG Engine (`dag_engine.py`) + Rust `portfolio_fast_core`** | Requiring live Airflow/Docker for every unit test | Validates Kahn topological sort, timeouts, retries, and SLAs in seconds with optional Rust acceleration (`SHA-256` / `CWE-1236`). |

---

## Project Structure

```text
10-dataops-orchestration/
├── README.md / README.en.md
├── .github/workflows/dataops-ci.yml
├── .env.example · compose.yaml · Containerfile · Containerfile.airflow · pyproject.toml
├── dags/                    # retail_dataops_daily_dag.py, retail_backfill_dag.py
├── dbt/                     # dbt_project.yml, profiles.yml, models/, tests/
├── docs/                    # OPERATIONAL_RUNBOOK.md
├── scripts/                 # deploy_dataops.ps1 (CWE-78)
├── sql/                     # 01_dataops_schema.sql, 02_dataops_monitoring.sql
├── src/dataops_orchestration/ # config, logger, security, dag_engine, tasks, dataops_validator, pipeline
└── tests/                   # 50 tests: topological DAG, retries, timeouts, SLA, backfill & OWASP
```

---

## Key Deliverables

- **Apache Airflow DAGs (`dags/`):**
  - `dags/retail_dataops_daily_dag.py`: modular daily DAG with `TaskGroup`, explicit `>>` dependencies, `catchup=False`, exponential-backoff `retries=3`, `execution_timeout`, `sla`, `on_failure_callback`, and zero top-level DB/HTTP calls.
  - `dags/retail_backfill_dag.py`: manual-trigger parameterized backfill DAG (`schedule=None`, strict `YYYY-MM-DD` `Param` validation).
- **Local DAG Engine & CLI (`src/dataops_orchestration/`):**
  - `dag_engine.py`: Kahn topological sort, cycle detection, exponential retries, per-task timeout enforcement (`TaskTimeoutError`), `UPSTREAM_FAILED` propagation, and SLA evaluation.
  - `tasks.py`: extraction, strict quality validation (`NaN`/`Inf` rejection), deduplication, deterministic SHA-256 PII pseudonymization, `CWE-1236` quarantine export (Rust-accelerated via `portfolio_fast_core` when installed, with automatic pure-Python fallback), idempotent per-date staging loads, dbt-parity marts, and automated quality gates.
  - `dataops_validator.py`: 12-control static/security validator for Airflow DAGs, dbt, Compose, GitHub Actions, SQL, rootless `Containerfile`, PowerShell scripts, and secret hygiene.
- **dbt-postgres Project (`dbt/`):** `env_var()`-only `profiles.yml`, `stg_orders`, `int_orders_enriched`, incremental `delete+insert` `mart_daily_sales`, schema tests, and singular test `assert_positive_daily_revenue.sql`.
- **Hardened Compose & CI/CD (`compose.yaml`, `Containerfile`, `.github/workflows/dataops-ci.yml`):** localhost-bound services (`127.0.0.1`), `no-new-privileges:true`, `cap_drop: [ALL]`, rootless `USER appuser`, and least-privilege `permissions: contents: read` GitHub Actions workflow.
- **Operational Runbook (`docs/OPERATIONAL_RUNBOOK.md`) & Monitoring SQL (`sql/02_dataops_monitoring.sql`).**

---

## Local Reproducible Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Audit Airflow DAGs, dbt, Compose, GitHub Actions, and OWASP controls (12 checks)
dataops-orchestrator --validate-dataops

# 2. Trigger a single logical-date DAG run on demand
dataops-orchestrator --date 2025-03-01 --json-summary

# 3. Run an idempotent multi-day backfill
dataops-orchestrator --start-date 2025-03-01 --end-date 2025-03-03 --json-summary

# 4. Run full functional and OWASP security test suite
pytest -q
```

---

## Cloud Deployment & Data Loading

### 1. Local Docker / Podman Compose Stack (Airflow + PostgreSQL)
```powershell
Copy-Item .env.example .env
# Populate real credentials in .env (never commit .env to Git)
.\scripts\deploy_dataops.ps1 -Target local-compose -ContainerCli podman
```
Airflow Webserver binds strictly to `http://127.0.0.1:8080` and PostgreSQL to `127.0.0.1:5432`.

### 2. Multi-Cloud Managed Airflow Deployment (GCP Cloud Composer · AWS MWAA · Azure Managed Airflow)

| Cloud / Service | DAG & `dbt/` Sync | Secrets Backend |
| :--- | :--- | :--- |
| **GCP Cloud Composer** | `.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket <bucket>` (OAuth ADC) | GCP Secret Manager (`POSTGRES_PASSWORD`, Airflow connections) |
| **AWS MWAA** | `aws s3 sync dags/ s3://<mwaa-bucket>/dags/` & `dbt/` under `s3://<mwaa-bucket>/dags/dbt/` | AWS Secrets Manager (`secrets.backend`) |
| **Azure Managed Airflow (ADF)** | Git sync or ADLS Gen2 container with Managed Identity | Azure Key Vault (`AzureKeyVaultBackend`) |

```powershell
# GCP Cloud Composer example (CWE-78 parameter-validated)
gcloud auth login
.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket us-central1-retail-composer-dags
```
Store `POSTGRES_PASSWORD` and connection credentials in your cloud Secrets Backend and trigger `retail_dataops_daily` or `retail_dataops_backfill` from the Airflow UI or CLI.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
