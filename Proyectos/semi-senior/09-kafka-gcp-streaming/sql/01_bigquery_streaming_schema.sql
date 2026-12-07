-- 01_bigquery_streaming_schema.sql
-- Tablas particionadas/clusterizadas para streaming en BigQuery + vista idempotente deduplicada.
-- Reemplazar `<PROJECT_ID>` antes de ejecutar en BigQuery Console.

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.streaming_retail`
OPTIONS (
    location = 'US',
    description = 'Dataset de eventos en tiempo real procesados por Kafka/PubSub + Dataflow.'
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
    description = 'Eventos de pedidos ingeridos en streaming (entrega at-least-once).',
    partition_expiration_days = 365
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.streaming_retail.window_metrics_1m` (
    window_start_utc TIMESTAMP NOT NULL,
    region STRING NOT NULL,
    event_count INT64 NOT NULL,
    total_amount FLOAT64 NOT NULL
)
PARTITION BY DATE(window_start_utc)
CLUSTER BY region
OPTIONS (
    description = 'Métricas agregadas por ventana tumbling de 1 minuto generadas por Dataflow.'
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.streaming_retail.dlq_events` (
    error_reason STRING NOT NULL,
    raw_payload STRING NOT NULL,
    failed_utc TIMESTAMP NOT NULL
)
PARTITION BY DATE(failed_utc)
OPTIONS (
    description = 'Registro de auditoría de eventos rechazados hacia Dead-Letter Queue.'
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
