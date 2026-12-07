{{ config(materialized='ephemeral') }}

SELECT
    order_id,
    order_date,
    customer_id,
    store_id,
    region,
    category,
    quantity,
    unit_price,
    discount_pct,
    gross_amount,
    net_amount,
    status,
    CASE WHEN status = 'completed' THEN 1 ELSE 0 END AS is_completed,
    CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END AS is_cancelled,
    CASE WHEN status = 'completed' THEN gross_amount ELSE 0 END AS completed_gross_amount,
    CASE WHEN status = 'completed' THEN net_amount ELSE 0 END AS completed_net_amount,
    CASE WHEN status = 'completed' THEN quantity ELSE 0 END AS completed_units
FROM {{ ref('stg_orders') }}
