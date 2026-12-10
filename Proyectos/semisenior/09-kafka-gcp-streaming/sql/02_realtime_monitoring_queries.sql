-- 02_realtime_monitoring_queries.sql
-- Consultas operativas de latencia, throughput, ventanas 1m y alertas SLA en BigQuery.

-- 1. Throughput y facturación por ventana tumbling de 1 minuto y región
SELECT
    window_start_utc,
    region,
    SUM(event_count) AS events_in_window,
    ROUND(SUM(total_amount), 2) AS gross_volume
FROM `<PROJECT_ID>.streaming_retail.window_metrics_1m`
WHERE window_start_utc >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
GROUP BY window_start_utc, region
ORDER BY window_start_utc DESC, region;

-- 2. Latencia end-to-end de ingesta (p50, p95, p99 en segundos) sobre eventos deduplicados
WITH lags AS (
    SELECT
        region,
        TIMESTAMP_DIFF(ingested_utc, event_ts, MILLISECOND) / 1000.0 AS lag_seconds
    FROM `<PROJECT_ID>.streaming_retail.vw_events_deduplicated`
    WHERE event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
)
SELECT
    region,
    COUNT(1) AS valid_events,
    ROUND(APPROX_QUANTILES(lag_seconds, 100)[OFFSET(50)], 3) AS p50_lag_sec,
    ROUND(APPROX_QUANTILES(lag_seconds, 100)[OFFSET(95)], 3) AS p95_lag_sec,
    ROUND(APPROX_QUANTILES(lag_seconds, 100)[OFFSET(99)], 3) AS p99_lag_sec
FROM lags
GROUP BY region
ORDER BY p95_lag_sec DESC;

-- 3. Tasa de error DLQ operativa (alerta si supera el 5% en la última hora)
WITH ok_cnt AS (
    SELECT COUNT(1) AS ok_events
    FROM `<PROJECT_ID>.streaming_retail.vw_events_deduplicated`
    WHERE ingested_utc >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
),
dlq_cnt AS (
    SELECT COUNT(1) AS failed_events
    FROM `<PROJECT_ID>.streaming_retail.dlq_events`
    WHERE failed_utc >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)
)
SELECT
    o.ok_events,
    d.failed_events,
    COALESCE(ROUND(SAFE_DIVIDE(d.failed_events, o.ok_events + d.failed_events) * 100.0, 2), 0.0) AS dlq_error_rate_pct,
    CASE
        WHEN SAFE_DIVIDE(d.failed_events, o.ok_events + d.failed_events) > 0.05 THEN 'ALERT_HIGH_DLQ'
        ELSE 'OK'
    END AS sla_status
FROM ok_cnt AS o
CROSS JOIN dlq_cnt AS d;
