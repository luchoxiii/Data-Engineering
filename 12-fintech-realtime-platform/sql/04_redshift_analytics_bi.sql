-- ============================================================================
-- Consultas Analíticas / BI Nativas para Amazon Redshift (Grafana / QuickSight)
-- Compatible con Amazon Redshift Provisioned y Serverless.
-- ============================================================================

-- 1. Tasa de fraude y volumen USD por hora (últimos 7 días)
SELECT
    DATE_TRUNC('hour', event_ts) AS hour_utc,
    COUNT(*) AS total_txs,
    SUM(CASE WHEN is_flagged_fraud THEN 1 ELSE 0 END) AS flagged_txs,
    ROUND(100.0 * SUM(CASE WHEN is_flagged_fraud THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS fraud_rate_pct,
    ROUND(SUM(amount_usd), 2) AS total_volume_usd,
    ROUND(SUM(CASE WHEN is_flagged_fraud THEN amount_usd ELSE 0 END), 2) AS flagged_volume_usd
FROM fintech_realtime.v_transactions_dedup
WHERE event_ts >= DATEADD(day, -7, GETDATE())
GROUP BY 1
ORDER BY 1 DESC;

-- 2. Distribución de alertas por severidad y país
SELECT
    country,
    severity,
    COUNT(*) AS alerts_count,
    ROUND(SUM(amount_usd), 2) AS exposure_usd,
    ROUND(AVG(CAST(risk_score AS DOUBLE PRECISION)), 1) AS avg_risk_score
FROM fintech_realtime.fintech_fraud_alerts
GROUP BY 1, 2
ORDER BY exposure_usd DESC;

-- 3. Top cuentas con mayor riesgo acumulado y reglas disparadas (LISTAGG nativo Redshift)
SELECT
    account_id,
    COUNT(*) AS alerts_count,
    MAX(risk_score) AS max_risk_score,
    ROUND(SUM(amount_usd), 2) AS flagged_volume_usd,
    LISTAGG(DISTINCT triggered_rules, ' | ') WITHIN GROUP (ORDER BY triggered_rules) AS rules_history
FROM fintech_realtime.fintech_fraud_alerts
GROUP BY 1
ORDER BY flagged_volume_usd DESC
LIMIT 25;
