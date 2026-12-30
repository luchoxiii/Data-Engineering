{{ config(materialized='table', tags=['gold', 'finops', 'kpis']) }}

WITH silver_orders AS (
    SELECT
        event_date,
        region,
        currency,
        channel,
        order_id,
        net_amount,
        ingestion_source
    FROM {{ source('silver', 'orders_clean') }}
    WHERE status = 'COMPLETED'
)

SELECT
    event_date,
    region,
    currency,
    channel,
    COUNT(DISTINCT order_id) AS orders_count,
    ROUND(SUM(net_amount), 2) AS gross_revenue,
    ROUND(AVG(net_amount), 2) AS avg_order_value,
    SUM(CASE WHEN ingestion_source = 'stream' THEN 1 ELSE 0 END) AS stream_orders_count,
    SUM(CASE WHEN ingestion_source = 'batch' THEN 1 ELSE 0 END) AS batch_orders_count
FROM silver_orders
GROUP BY 1, 2, 3, 4
