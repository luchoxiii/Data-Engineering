-- Apache Flink SQL 1.19: Detección de fraude stateful en tiempo real (Kafka -> Flink CEP -> Alerts)
-- Datos 100% sintéticos y tokenizados (sin PANs reales ni credenciales embebidas).
-- Normaliza montos a USD mediante FX explícito antes de evaluar umbrales y ventanas.

CREATE TABLE kafka_transactions_raw (
    tx_id STRING,
    account_id STRING,
    card_token STRING,
    merchant_id STRING,
    merchant_category STRING,
    country STRING,
    currency STRING,
    amount DOUBLE,
    channel STRING,
    event_ts TIMESTAMP_LTZ(3),
    schema_version STRING,
    WATERMARK FOR event_ts AS event_ts - INTERVAL '30' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'fintech.transactions.raw',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
    'properties.group.id' = 'flink-fintech-fraud-engine',
    'properties.auto.offset.reset' = 'earliest',
    'scan.startup.mode' = 'group-offsets',
    'format' = 'json',
    'json.timestamp-format.standard' = 'ISO-8601',
    'json.ignore-parse-errors' = 'true'
);

CREATE TABLE kafka_fraud_alerts (
    tx_id STRING,
    account_id STRING,
    alert_rule STRING,
    severity STRING,
    amount_usd DOUBLE,
    detected_at TIMESTAMP_LTZ(3),
    PRIMARY KEY (tx_id, alert_rule) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'fintech.fraud.alerts',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_SERVERS}',
    'key.format' = 'json',
    'value.format' = 'json',
    'value.json.timestamp-format.standard' = 'ISO-8601'
);

-- Vista normalizada a USD (evita falsos positivos en divisas de baja paridad como ARS/MXN/BRL)
CREATE VIEW v_transactions_usd AS
SELECT
    tx_id,
    account_id,
    card_token,
    merchant_id,
    LOWER(merchant_category) AS merchant_category,
    UPPER(country) AS country,
    UPPER(currency) AS currency,
    ROUND(
        amount * CASE UPPER(currency)
            WHEN 'USD' THEN 1.0
            WHEN 'EUR' THEN 1.08
            WHEN 'GBP' THEN 1.27
            WHEN 'BRL' THEN 0.20
            WHEN 'MXN' THEN 0.058
            WHEN 'ARS' THEN 0.001
            ELSE 1.0
        END,
        2
    ) AS amount_usd,
    channel,
    event_ts
FROM kafka_transactions_raw
WHERE tx_id IS NOT NULL AND amount > 0;

-- 1. Regla de velocidad (Window TVF HOP 1.19: ventana deslizante de 60s con salto de 10s por cuenta)
CREATE VIEW v_velocity_alerts AS
SELECT
    MAX(tx_id) AS tx_id,
    account_id,
    'CARD_VELOCITY_BURST' AS alert_rule,
    'HIGH' AS severity,
    SUM(amount_usd) AS amount_usd,
    CAST(window_end AS TIMESTAMP_LTZ(3)) AS detected_at
FROM TABLE(
    HOP(
        TABLE v_transactions_usd,
        DESCRIPTOR(event_ts),
        INTERVAL '10' SECOND,
        INTERVAL '60' SECOND
    )
)
GROUP BY
    window_start,
    window_end,
    account_id
HAVING COUNT(DISTINCT tx_id) >= 4;

-- 2. Regla CEP de viaje imposible (MATCH_RECOGNIZE: dos países distintos en < 180s)
CREATE VIEW v_impossible_travel_alerts AS
SELECT
    second_tx_id AS tx_id,
    account_id,
    'IMPOSSIBLE_TRAVEL' AS alert_rule,
    'CRITICAL' AS severity,
    second_amount_usd AS amount_usd,
    second_ts AS detected_at
FROM v_transactions_usd
MATCH_RECOGNIZE (
    PARTITION BY account_id
    ORDER BY event_ts
    MEASURES
        B.tx_id AS second_tx_id,
        B.amount_usd AS second_amount_usd,
        B.event_ts AS second_ts
    ONE ROW PER MATCH
    AFTER MATCH SKIP PAST LAST ROW
    PATTERN (A B) WITHIN INTERVAL '180' SECOND
    DEFINE
        A AS TRUE,
        B AS B.country <> A.country
);

-- 3. Reglas de monto anómalo (>= $5,000 USD) y MCC de alto riesgo (>= $1,500 USD)
CREATE VIEW v_high_amount_and_mcc_alerts AS
SELECT
    tx_id,
    account_id,
    CASE
        WHEN amount_usd >= 5000.0 THEN 'HIGH_AMOUNT_ANOMALY'
        ELSE 'HIGH_RISK_MCC_SPIKE'
    END AS alert_rule,
    CASE
        WHEN amount_usd >= 5000.0 THEN 'HIGH'
        ELSE 'MEDIUM'
    END AS severity,
    amount_usd,
    event_ts AS detected_at
FROM v_transactions_usd
WHERE amount_usd >= 5000.0
   OR (merchant_category IN ('crypto_exchange', 'online_gaming', 'wire_transfer') AND amount_usd >= 1500.0);

-- 4. Publicación unificada e idempotente de alertas hacia Kafka
INSERT INTO kafka_fraud_alerts
SELECT tx_id, account_id, alert_rule, severity, amount_usd, detected_at FROM v_velocity_alerts
UNION ALL
SELECT tx_id, account_id, alert_rule, severity, amount_usd, detected_at FROM v_impossible_travel_alerts
UNION ALL
SELECT tx_id, account_id, alert_rule, severity, amount_usd, detected_at FROM v_high_amount_and_mcc_alerts;
