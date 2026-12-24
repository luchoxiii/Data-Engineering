# 10. DataOps y Orquestación (Apache Airflow + dbt + PostgreSQL + CI/CD)

> **Idioma / Language:** **Español** | [English](README.en.md)

Automatización end-to-end de pipelines de datos aplicando principios **DataOps**: orquestación declarativa con **Apache Airflow**, transformaciones y tests con **dbt-postgres**, despliegue reproducible con **Docker/Podman Compose**, integración continua con **GitHub Actions**, gestión segura de secretos fuera del repositorio y observabilidad de SLAs, reintentos y backfills idempotentes.

---

## Tipo de arquitectura

**DataOps & Orquestación Declarativa orientada a DAGs (Apache Airflow + dbt ELT + CI/CD GitHub Actions + Quality Gates + Backfill Idempotente)**

```mermaid
flowchart LR
    CI["GitHub Actions CI/CD\n(compileall · --validate-dataops · pytest OWASP · Backfill Smoke)"] --> DAG["Apache Airflow DAGs\n(0 6 * * * · catchup=False · retries · SLA)"]
    DAG --> T1["extract_orders_batch"]
    T1 --> T2["validate_and_quarantine\n(PII SHA-256 · Rust CWE-1236)"]
    T2 -->|Inválidos| Q["Cuarentena CSV\nsanitizada CWE-1236"]
    T2 -->|Válidos| T3["load_staging_postgres\n(delete+insert por logical_date)"]
    T3 --> T4["dbt_run_models\n(stg → int → mart_daily_sales)"]
    T4 --> T5["dbt_test_quality\n(Schema + Singular Tests)"]
    T5 --> T6["publish_ops_metrics_and_alerts\n(dag_run_audit · task_run_audit · sla_alerts)"]
```

### ¿Por qué esta arquitectura? (Decisiones arquitectónicas y Trade-offs)

| Decisión arquitectónica | Alternativa descartada | Justificación técnica |
| :--- | :--- | :--- |
| **Airflow declarativo (`TaskGroup` + `catchup=False` + `retries`)** | Cron jobs encadenados sin estado | Aísla fallos por tarea (`UPSTREAM_FAILED`), aplica backoff exponencial, controla `execution_timeout` y audita SLAs por corrida. |
| **Backfill parametrizado (`delete+insert` por `logical_date`)** | Reprocesar todo el histórico o sobrescribir sin fecha | Permite re-ejecutar rangos de fechas pasadas (`retail_backfill_dag`) de forma 100% idempotente sin duplicar ventas. |
| **Quality Gates (`dbt test` + CI/CD en Pull Request)** | Desplegar DAGs y modelos SQL sin validación automática | Bloquea ciclos en DAGs, credenciales filtradas, `NaN`/`Inf` y regresiones de negocio antes de llegar a producción. |
| **Motor DAG local (`dag_engine.py`) + Rust `portfolio_fast_core`** | Depender de Airflow/Docker vivo en cada prueba | Permite probar ordenamiento topológico (Kahn), timeouts, retries y SLA en segundos con aceleración Rust opcional (`SHA-256` / `CWE-1236`). |

---

## Estructura del proyecto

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
└── tests/                   # 50 tests: DAG topológico, retries, timeouts, SLA, backfill y OWASP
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

### 2. Despliegue Multi-Cloud (GCP Cloud Composer · AWS MWAA · Azure Managed Airflow)

| Nube / Servicio | Sincronización de DAGs y `dbt/` | Backend de Secretos |
| :--- | :--- | :--- |
| **GCP Cloud Composer** | `.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket <bucket>` (ADC OAuth) | GCP Secret Manager (`POSTGRES_PASSWORD`, conexiones Airflow) |
| **AWS MWAA** | `aws s3 sync dags/ s3://<mwaa-bucket>/dags/` y `dbt/` en `s3://<mwaa-bucket>/dags/dbt/` | AWS Secrets Manager (`secrets.backend`) |
| **Azure Managed Airflow (ADF)** | Integración Git directa al repo o contenedor ADLS Gen2 con Managed Identity | Azure Key Vault (`AzureKeyVaultBackend`) |

```powershell
# Ejemplo GCP Cloud Composer (validado contra CWE-78)
gcloud auth login
.\scripts\deploy_dataops.ps1 -Target gcp-composer -ComposerBucket us-central1-retail-composer-dags
```
Configurar `POSTGRES_PASSWORD` y credenciales de conexión en el gestor de secretos de tu nube y disparar `retail_dataops_daily` o `retail_dataops_backfill` desde la consola de Airflow.

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
