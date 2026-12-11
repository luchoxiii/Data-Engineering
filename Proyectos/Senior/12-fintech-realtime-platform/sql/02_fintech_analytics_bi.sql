-- Consultas analíticas BI y monitoreo antifraude en tiempo real (Google BigQuery Standard SQL)

-- 1. Resumen horario de volumen, monto y tasa de alertas por severidad
SELECT
    TIMESTAMP_TRUNC(event_ts, HOUR) AS hour_utc,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN is_flagged_fraud THEN 1 ELSE 0 END) AS flagged_tx,
    ROUND(100.0 * SAFE_DIVIDE(SUM(CASE WHEN is_flagged_fraud THEN 1 ELSE 0 END), COUNT(*)), 2) AS alert_rate_pct,
    ROUND(SUM(amount_usd), 2) AS total_volume_usd,
    ROUND(SUM(CASE WHEN is_flagged_fraud THEN amount_usd ELSE 0 END), 2) AS flagged_volume_usd
FROM `fintech_realtime.v_transactions_dedup`
WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY 1
ORDER BY 1 DESC;

-- 2. Ranking de cuentas de mayor riesgo acumulado (para investigación SOC/Fraude)
SELECT
    account_id,
    COUNT(*) AS alerts_count,
    MAX(risk_score) AS max_risk_score,
    ROUND(SUM(amount_usd), 2) AS exposed_amount_usd,
    STRING_AGG(DISTINCT severity, ', ') AS severities
FROM `fintech_realtime.fintech_fraud_alerts`
WHERE alert_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY account_id
ORDER BY max_risk_score DESC, exposed_amount_usd DESC
LIMIT 25;

-- 3. Distribución de alertas por regla y país
SELECT
    country,
    triggered_rules,
    severity,
    COUNT(*) AS alert_count,
    ROUND(AVG(amount_usd), 2) AS avg_amount_usd
FROM `fintech_realtime.fintech_fraud_alerts`
WHERE alert_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY 1, 2, 3
ORDER BY alert_count DESC;
