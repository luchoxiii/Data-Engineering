-- ============================================================================
-- Google Cloud BigQuery DDL — Plataforma Fintech en Tiempo Real
-- Datos tokenizados (card_token_sha256); cero PANs reales ni PII en claro.
-- Para Amazon Redshift, ver el DDL nativo dedicado en sql/03_redshift_ddl.sql.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS `fintech_realtime`
OPTIONS (
    description = 'Serving analítico fintech en tiempo real (PCI-DSS tokenized)'
);

-- 1. BigQuery: Ledger histórico particionado por día y clusterizado por account_id / country
CREATE TABLE IF NOT EXISTS `fintech_realtime.fintech_transactions_hist` (
    tx_id               STRING     NOT NULL,
    account_id          STRING     NOT NULL,
    card_token_sha256   STRING     NOT NULL,
    merchant_id         STRING     NOT NULL,
    merchant_category   STRING     NOT NULL,
    country             STRING     NOT NULL,
    currency            STRING     NOT NULL,
    amount_orig         NUMERIC    NOT NULL,
    amount_usd          NUMERIC    NOT NULL,
    channel             STRING     NOT NULL,
    event_ts            TIMESTAMP  NOT NULL,
    event_date          DATE       NOT NULL,
    is_late             BOOL       NOT NULL,
    risk_score          INT64      NOT NULL,
    is_flagged_fraud    BOOL       NOT NULL,
    triggered_rules     STRING,
    partition_id        INT64      NOT NULL,
    offset_id           INT64      NOT NULL,
    ingested_utc        TIMESTAMP  NOT NULL
)
PARTITION BY event_date
CLUSTER BY account_id, country, is_flagged_fraud
OPTIONS (
    description = 'Ledger histórico inmutable de transacciones fintech sincronizado desde Delta Lake',
    require_partition_filter = TRUE
);

-- 2. BigQuery: Tabla de alertas antifraude (idempotente por tx_id vía row_ids / MERGE)
CREATE TABLE IF NOT EXISTS `fintech_realtime.fintech_fraud_alerts` (
    tx_id               STRING     NOT NULL,
    account_id          STRING     NOT NULL,
    country             STRING     NOT NULL,
    merchant_category   STRING     NOT NULL,
    amount_usd          NUMERIC    NOT NULL,
    risk_score          INT64      NOT NULL,
    severity            STRING     NOT NULL,
    triggered_rules     STRING     NOT NULL,
    event_ts            TIMESTAMP  NOT NULL,
    alert_date          DATE       NOT NULL,
    detected_utc        TIMESTAMP  NOT NULL
)
PARTITION BY alert_date
CLUSTER BY severity, account_id
OPTIONS (
    description = 'Alertas antifraude stateful generadas por Flink / motor de reglas'
);

-- 3. Vista deduplicada para BI (PARTITION BY event_date, tx_id permite pushdown de require_partition_filter = TRUE)
CREATE OR REPLACE VIEW `fintech_realtime.v_transactions_dedup` AS
SELECT * EXCEPT (rn)
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY event_date, tx_id ORDER BY ingested_utc DESC) AS rn
    FROM `fintech_realtime.fintech_transactions_hist`
)
WHERE rn = 1;
