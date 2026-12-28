-- 01_bigquery_streaming_schema.sql
-- Tablas particionadas/clusterizadas gobernadas (labels + retención GDPR) para streaming en BigQuery
-- + vistas canónicas deduplicadas (eventos y ventanas late-arriving) + RBAC de privilegios mínimos.
-- Reemplazar `<PROJECT_ID>`, `<BQ_LOCATION>` (ej. US, EU) y `<WORKER_SA_EMAIL>` antes de ejecutar.

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.streaming_retail`
OPTIONS (
    location = '<BQ_LOCATION>',
    description = 'Dataset de eventos en tiempo real procesados por Kafka/PubSub + Dataflow.',
    labels = [
        ('owner', 'data-platform-team'),
        ('domain', 'retail'),
        ('classification', 'confidential_streaming')
    ]
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.streaming_retail.events_processed` (
    event_id STRING NOT NULL,
    event_type STRING NOT NULL,
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    store_id STRING NOT NULL,
    region STRING NOT NULL,
    currency STRING NOT NULL,
    amount FLOAT64 NOT NULL,
    event_ts TIMESTAMP NOT NULL,
    window_start_utc TIMESTAMP,
    ingested_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_ts)
CLUSTER BY region, event_type, store_id
OPTIONS (
    description = 'Eventos de pedidos ingeridos en streaming (entrega at-least-once, retención 365 días).',
    partition_expiration_days = 365,
    labels = [('classification', 'confidential_streaming'), ('retention_days', '365')]
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.streaming_retail.window_metrics_1m` (
    window_start_utc TIMESTAMP NOT NULL,
    region STRING NOT NULL,
    currency STRING NOT NULL,
    event_count INT64 NOT NULL,
    total_amount FLOAT64 NOT NULL,
    window_emitted_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(window_start_utc)
CLUSTER BY region, currency
OPTIONS (
    description = 'Deltas de métricas por ventana tumbling de 1 minuto generadas por Dataflow (DISCARDING, aditivas sin doble conteo).',
    partition_expiration_days = 365,
    labels = [('classification', 'internal_analytics'), ('retention_days', '365')]
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.streaming_retail.dlq_events` (
    error_reason STRING NOT NULL,
    raw_payload STRING NOT NULL,
    failed_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(failed_utc)
OPTIONS (
    description = 'Auditoría de eventos rechazados hacia DLQ (payload redactado de PII, retención acotada 30 días).',
    partition_expiration_days = 30,
    labels = [('classification', 'restricted_dlq'), ('retention_days', '30')]
);

-- Vista canónica deduplicada por event_id (garantiza semántica exactly-once en lectura BI)
CREATE OR REPLACE VIEW `<PROJECT_ID>.streaming_retail.vw_events_deduplicated` AS
SELECT
    event_id,
    event_type,
    order_id,
    customer_id,
    store_id,
    region,
    currency,
    amount,
    event_ts,
    ingested_utc
FROM `<PROJECT_ID>.streaming_retail.events_processed`
WHERE NOT IS_NAN(amount)
  AND NOT IS_INF(amount)
  AND amount > 0
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY event_id
    ORDER BY ingested_utc ASC
) = 1;

-- Vista canónica de ventanas tumbling (agrega deltas DISCARDING por ventana, región y moneda sin mezclar divisas ni duplicar totales)
CREATE OR REPLACE VIEW `<PROJECT_ID>.streaming_retail.vw_window_metrics_latest` AS
SELECT
    window_start_utc,
    region,
    currency,
    SUM(event_count) AS event_count,
    ROUND(SUM(total_amount), 2) AS total_amount,
    MAX(window_emitted_utc) AS window_emitted_utc
FROM `<PROJECT_ID>.streaming_retail.window_metrics_1m`
GROUP BY window_start_utc, region, currency;

-- Privilegios mínimos (OWASP A01)
GRANT `roles/bigquery.dataEditor`
ON SCHEMA `<PROJECT_ID>.streaming_retail`
TO 'serviceAccount:<WORKER_SA_EMAIL>';

GRANT `roles/bigquery.dataViewer`
ON SCHEMA `<PROJECT_ID>.streaming_retail`
TO 'group:bi-streaming-analysts@example.com';
