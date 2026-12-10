# Manual Operativo DataOps — Recuperación ante Fallos, Backfills y SLA

## 1. Arquitectura de control y alertas

El DAG `retail_dataops_daily` ejecuta 6 etapas con dependencias explícitas:
`extract_orders_batch` → `validate_and_quarantine` → `load_staging_postgres` → `dbt_run_models` → `dbt_test_quality` → `publish_ops_metrics_and_alerts`.

| Evento operativo | Severidad | Acción automática | Acción del operador (On-Call) |
|---|---|---|---|
| Fallo transitorio de DB / I/O | `WARNING` | Reintento automático (`retries=3`, backoff exponencial) | Monitorear si supera 2 reintentos |
| Timeout de tarea (`>15 min`) | `CRITICAL` | Cancela tarea, marca `FAILED`, bloquea downstream (`UPSTREAM_FAILED`) | Revisar locks en PostgreSQL y tamaño del archivo fuente |
| Tasa de error/cuarentena `>15%` | `WARNING` | Registra alerta en `ops.sla_alerts` y exporta CSV sanitizado | Auditar archivo `quarantine_<YYYY-MM-DD>.csv` con el equipo origen |
| Fallo en `dbt_test_quality` | `CRITICAL` | Detiene publicación de métricas y emite alerta | Corregir origen o modelo, luego re-ejecutar tarea desde Airflow |
| Incumplimiento de SLA (`>30 min`) | `CRITICAL` | Registra `SLA_BREACH` en `ops.sla_alerts` | Verificar concurrencia del scheduler y recursos del worker |

## 2. Procedimiento de recuperación ante fallos

### 2.1 Fallo en extracción o validación (`extract_orders_batch` / `validate_and_quarantine`)
1. Confirmar que el archivo `orders_<YYYY-MM-DD>.csv` exista y no exceda `MAX_INPUT_FILE_MB`.
2. Revisar los motivos de rechazo en `data/quarantine/quarantine_<YYYY-MM-DD>.csv`.
3. Una vez corregido el archivo fuente, relanzar únicamente esa fecha (idempotente):
   ```powershell
   dataops-orchestrator --date 2025-03-02
   ```

### 2.2 Fallo en transformación o pruebas de calidad (`dbt_run_models` / `dbt_test_quality`)
1. Inspeccionar la consulta de test fallida (`dbt test --store-failures` en PostgreSQL o tabla `ops.task_run_audit`).
2. Como `mart_daily_sales` usa `incremental_strategy='delete+insert'` con `unique_key=['order_date', 'region', 'category']`, corregir el defecto y volver a ejecutar la fecha no genera duplicados.

### 2.3 Recuperación mediante Backfill histórico (rango de fechas)
1. En modo local / CI:
   ```powershell
   dataops-orchestrator --start-date 2025-03-01 --end-date 2025-03-03 --json-summary
   ```
2. En Apache Airflow (CLI o disparo manual del DAG `retail_dataops_backfill`):
   ```bash
   airflow dags backfill retail_dataops_daily --start-date 2025-03-01 --end-date 2025-03-03
   ```

## 3. Gestión y rotación de secretos (OWASP A02 / A05)
- Ninguna credencial (`POSTGRES_PASSWORD`, `AIRFLOW_FERNET_KEY`, `AIRFLOW_WEBSERVER_SECRET_KEY`) reside en Git.
- En local se proveen mediante `.env` (ignorado en `.gitignore`) o gestor de secretos del host.
- En producción se inyectan desde **GCP Secret Manager** (Cloud Composer) o **AWS Secrets Manager** (MWAA) / **GitHub Actions Encrypted Secrets**, rotando claves cada 90 días.
