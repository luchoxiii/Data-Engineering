-- ============================================================================
-- Amazon Redshift DDL (Provisioned & Serverless) — Plataforma Fintech en Tiempo Real
-- Datos tokenizados (card_token_sha256); cero PANs reales ni PII en claro.
-- Upsert idempotente vía tabla temporal staging + DELETE USING + INSERT.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS fintech_realtime;

-- 1. Ledger histórico distribuido por account_id y ordenado por event_ts
CREATE TABLE IF NOT EXISTS fintech_realtime.fintech_transactions_hist (
    tx_id               VARCHAR(64)    NOT NULL ENCODE ZSTD,
    account_id          VARCHAR(32)    NOT NULL DISTKEY ENCODE ZSTD,
    card_token_sha256   CHAR(64)       NOT NULL ENCODE ZSTD,
    merchant_id         VARCHAR(32)    NOT NULL ENCODE ZSTD,
    merchant_category   VARCHAR(32)    NOT NULL ENCODE BYTEDICT,
    country             CHAR(2)        NOT NULL ENCODE BYTEDICT,
    currency            CHAR(3)        NOT NULL ENCODE BYTEDICT,
    amount_orig         DECIMAL(14, 2) NOT NULL ENCODE AZ64,
    amount_usd          DECIMAL(14, 2) NOT NULL ENCODE AZ64,
    channel             VARCHAR(24)    NOT NULL ENCODE BYTEDICT,
    event_ts            TIMESTAMPTZ    NOT NULL SORTKEY ENCODE RAW,
    is_late             BOOLEAN        NOT NULL ENCODE RAW,
    risk_score          SMALLINT       NOT NULL ENCODE AZ64,
    is_flagged_fraud    BOOLEAN        NOT NULL ENCODE RAW,
    triggered_rules     VARCHAR(256)   ENCODE ZSTD,
    partition_id        INTEGER        NOT NULL ENCODE AZ64,
    offset_id           BIGINT         NOT NULL ENCODE AZ64,
    ingested_utc        TIMESTAMPTZ    NOT NULL ENCODE AZ64,
    PRIMARY KEY (tx_id)
);

-- 2. Alertas antifraude distribuidas por account_id y ordenadas por detected_utc
CREATE TABLE IF NOT EXISTS fintech_realtime.fintech_fraud_alerts (
    tx_id               VARCHAR(64)    NOT NULL ENCODE ZSTD,
    account_id          VARCHAR(32)    NOT NULL DISTKEY ENCODE ZSTD,
    country             CHAR(2)        NOT NULL ENCODE BYTEDICT,
    merchant_category   VARCHAR(32)    NOT NULL ENCODE BYTEDICT,
    amount_usd          DECIMAL(14, 2) NOT NULL ENCODE AZ64,
    risk_score          SMALLINT       NOT NULL ENCODE AZ64,
    severity            VARCHAR(16)    NOT NULL ENCODE BYTEDICT,
    triggered_rules     VARCHAR(256)   NOT NULL ENCODE ZSTD,
    event_ts            TIMESTAMPTZ    NOT NULL ENCODE AZ64,
    detected_utc        TIMESTAMPTZ    NOT NULL SORTKEY ENCODE RAW,
    PRIMARY KEY (tx_id)
);

-- 3. Vista deduplicada compatible con Amazon Redshift (sin sintaxis BigQuery EXCEPT)
CREATE OR REPLACE VIEW fintech_realtime.v_transactions_dedup AS
SELECT
    tx_id,
    account_id,
    card_token_sha256,
    merchant_id,
    merchant_category,
    country,
    currency,
    amount_orig,
    amount_usd,
    channel,
    event_ts,
    is_late,
    risk_score,
    is_flagged_fraud,
    triggered_rules,
    partition_id,
    offset_id,
    ingested_utc
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY tx_id ORDER BY ingested_utc DESC) AS rn
    FROM fintech_realtime.fintech_transactions_hist
) ranked
WHERE rn = 1;
