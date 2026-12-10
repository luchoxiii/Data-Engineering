# 10. DataOps y Orquestación (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** **Español** | [English](README.en.md)

Automatización end-to-end de pipelines de datos aplicando principios **DataOps**: orquestación declarativa con **Apache Airflow**, transformaciones y tests con **dbt-postgres**, despliegue reproducible con **Docker/Podman Compose**, integración continua con **GitHub Actions**, gestión segura de secretos fuera del repositorio y observabilidad de SLAs, reintentos y backfills idempotentes.

---

## Tipo de arquitectura

**DataOps & Orquestación Declarativa orientada a DAGs (Apache Airflow + dbt ELT + CI/CD GitHub Actions + Quality Gates + Backfill Idempotente)**

```text
GitHub PR / Push
   └──▶ CI/CD GitHub Actions (compileall + --validate-dataops + pytest OWASP + backfill smoke)
                                          │
                                          ▼
                            Apache Airflow DAGs (Compose / Cloud Composer)
                      [schedule 0 6 * * * | catchup=False | retries | timeouts | SLA]
                                          │
         ┌────────────────────────────────┴────────────────────────────────┐
         ▼                                                                 ▼
  extract_orders_batch ──▶ validate_and_quarantine ──▶ load_staging_postgres
         │                        │                                        │
         │                (CSV sanitizado CWE-1236)                        ▼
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

## Entregables implementados

- **DAGs Apache Airflow (`dags/`):**
  - `dags/retail_dataops_daily_dag.py`: DAG diario modular con `TaskGroup`, dependencias explícitas (`>>`), `catchup=False`, `retries=3` con backoff exponencial, `execution_timeout`, `sla`, `on_failure_callback` y cero llamadas DB/HTTP en top-level.
  - `dags/retail_backfill_dag.py`: DAG parametrizado bajo demanda (`schedule=None`, `Param` con regex `YYYY-MM-DD`) para reprocesar rangos históricos de forma idempotente.
- **Motor DAG local y CLI (`src/dataops_orchestration/`):**
  - `dag_engine.py`: orden topológico (Kahn), detección de ciclos, retries exponenciales, enforcement de timeout por tarea (`TaskTimeoutError`), propagación `UPSTREAM_FAILED` y monitoreo de SLA.
  - `tasks.py`: extracción, validación estricta (`NaN`/`Inf`), deduplicación, pseudonimización PII `SHA-256`, cuarentena anti-`CWE-1236` (acelerado con `portfolio_fast_core` en Rust si está instalado, con fallback transparente a Python puro), carga idempotente por `logical_date`, materialización equivalente a `dbt` y quality gates automáticos.
  - `dataops_validator.py`: auditoría automatizada de **12 controles** sobre DAGs, dbt, Compose, GitHub Actions, SQL, `Containerfile`, scripts y secretos.
- **Proyecto dbt-postgres (`dbt/`):** `dbt_project.yml`, `profiles.yml` 100% vía `env_var()`, `stg_orders`, `int_orders_enriched`, `mart_daily_sales` (incremental `delete+insert` idempotente), tests de esquema y test singular `assert_positive_daily_revenue.sql`.
- **Docker/Podman Compose endurecido (`compose.yaml` + `Containerfile`):** PostgreSQL 16 + Airflow 2.10 enlazados solo a `127.0.0.1`, `no-new-privileges:true`, `cap_drop: [ALL]`, credenciales obligatorias vía `.env` (`${POSTGRES_PASSWORD:?}`), contenedor rootless con `USER appuser`.
- **CI/CD GitHub Actions (`.github/workflows/dataops-ci.yml`):** `permissions: contents: read`, validación estática, `--validate-dataops`, `pytest -W error` y smoke test de backfill multi-día en cada Pull Request.
- **Manual operativo (`docs/OPERATIONAL_RUNBOOK.md`) y monitoreo (`sql/02_dataops_monitoring.sql`).**

---

## Ejecución local reproducible (sin Docker/Airflow vivo)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. Auditar DAGs, dbt, Compose, GitHub Actions y controles OWASP (12 controles)
dataops-orchestrator --validate-dataops

# 2. Ejecutar DAG diario bajo demanda para una fecha lógica
dataops-orchestrator --date 2025-03-01 --json-summary

# 3. Ejecutar backfill idempotente multi-día (3 particiones)
dataops-orchestrator --start-date 2025-03-01 --end-date 2025-03-03 --json-summary

# 4. Ejecutar suite completa de pruebas funcionales y seguridad OWASP
pytest -q
```

---

## Despliegue y carga en la nube

### 1. Stack local Docker / Podman Compose (Airflow + PostgreSQL)
```powershell
Copy-Item .env.example .env
# Editar .env definiendo contraseñas reales para POSTGRES_PASSWORD, AIRFLOW_FERNET_KEY,
# AIRFLOW_WEBSERVER_SECRET_KEY y AIRFLOW_ADMIN_PASSWORD (nunca comitear .env)
.\scripts\deploy_dataops.ps1 -Target local-compose -ContainerCli podman
```
La UI de Airflow queda disponible únicamente en `http://127.0.0.1:8080` y PostgreSQL en `127.0.0.1:5432`.

### 2. Despliegue en GCP Cloud Composer / Managed Airflow
```powershell
# Autenticación ADC y sincronización validada (CWE-78) de DAGs y proyecto dbt hacia el bucket de Composer
gcloud auth login
.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket us-central1-retail-composer-dags
```
Configurar `POSTGRES_PASSWORD` y credenciales de conexión en **GCP Secret Manager** (backend de secretos de Cloud Composer) y disparar `retail_dataops_daily` o `retail_dataops_backfill` desde la consola de Airflow.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
