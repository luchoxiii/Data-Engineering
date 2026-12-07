-- Consultas operativas de observabilidad DataOps (SLA, retries, calidad y backfills)

-- 1. Tasa de éxito y duración promedio por DAG en los últimos 30 días
SELECT
    dag_id,
    COUNT(*) AS total_runs,
    SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_runs,
    ROUND(100.0 * SUM(CASE WHEN status = 'SUCCESS' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS success_rate_pct,
    ROUND(AVG(duration_ms), 2) AS avg_duration_ms,
    ROUND(MAX(error_rate_pct), 2) AS max_error_rate_pct
FROM ops.dag_run_audit
GROUP BY dag_id
ORDER BY dag_id;

-- 2. Tareas con mayor cantidad de reintentos o fallos
SELECT
    task_id,
    COUNT(*) AS executions,
    SUM(CASE WHEN attempts > 1 THEN 1 ELSE 0 END) AS retried_executions,
    SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_executions,
    ROUND(AVG(duration_ms), 2) AS avg_task_ms
FROM ops.task_run_audit
GROUP BY task_id
ORDER BY failed_executions DESC, retried_executions DESC;

-- 3. Completitud de particiones diarias (detección de huecos que requieren backfill)
SELECT
    order_date,
    COUNT(DISTINCT region) AS active_regions,
    SUM(completed_orders) AS completed_orders,
    SUM(net_revenue) AS total_net_revenue
FROM marts.mart_daily_sales
GROUP BY order_date
ORDER BY order_date DESC;

-- 4. Alertas operativas recientes (SLA y umbrales de calidad)
SELECT
    created_utc,
    logical_date,
    severity,
    alert_code,
    message
FROM ops.sla_alerts
ORDER BY created_utc DESC
LIMIT 50;
