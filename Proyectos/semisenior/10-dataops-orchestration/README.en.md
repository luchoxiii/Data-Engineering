# 10. DataOps & Orchestration (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** [Español](README.md) | **English**

End-to-end data pipeline automation following **DataOps** principles: declarative orchestration with **Apache Airflow**, **dbt-postgres** transformations and quality tests, hardened **Docker/Podman Compose** deployment, **GitHub Actions** CI/CD quality gates, externalized secret management, and full observability for SLAs, retries, timeouts, and idempotent backfills.

---

## Architecture Pattern

**Declarative DAG-Driven DataOps & Orchestration (Apache Airflow + dbt ELT + GitHub Actions CI/CD + Quality Gates + Idempotent Backfill)**

```text
GitHub PR / Push
   └──▶ GitHub Actions CI (compileall + --validate-dataops + OWASP pytest + backfill smoke)
                                          │
                                          ▼
                            Apache Airflow DAGs (Compose / Cloud Composer)
                      [schedule 0 6 * * * | catchup=False | retries | timeouts | SLA]
                                          │
         ┌────────────────────────────────┴────────────────────────────────┐
         ▼                                                                 ▼
  extract_orders_batch ──▶ validate_and_quarantine ──▶ load_staging_postgres
         │                        │                                        │
         │               (CWE-1236 sanitized CSV)                          ▼
         │                                                          dbt_run_models
         │                                                     (stg -> int -> mart_daily_sales)
         │                                                                 │
         │                                                                 ▼
         │                                                          dbt_test_quality
         │                                                                 │
         └──────────────────────────▶ publish_ops_metrics_and_alerts ◀─────┘
                                      (dag_run_audit + task_run_audit + sla_alerts)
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

### 2. Cloud Composer / Managed Airflow Deployment (GCP)
```powershell
gcloud auth login
.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket us-central1-retail-composer-dags
```
Store `POSTGRES_PASSWORD` and connection credentials in **GCP Secret Manager** (configured as Airflow's Secrets Backend) and trigger `retail_dataops_daily` or `retail_dataops_backfill` from the Airflow UI or CLI.

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
