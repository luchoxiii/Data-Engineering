{{ config(materialized='table', tags=['gold', 'finance', 'audit']) }}

WITH completed_orders AS (
    SELECT
        order_id,
        order_date,
        net_amount_usd
    FROM {{ ref('orders_silver') }}
    WHERE status = 'completed'
),
raw_payments AS (
    SELECT
        TRIM(payment_id) AS payment_id,
        TRIM(order_id) AS order_id,
        LOWER(TRIM(payment_token_sha)) AS payment_token_sha,
        CAST(settlement_date AS DATE) AS settlement_date,
        ROUND(CAST(settled_amount_usd AS NUMERIC), 2) AS settled_amount_usd,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(payment_id)
            ORDER BY CAST(settlement_date AS DATE) DESC
        ) AS rn
    FROM {{ source('bronze', 'payments_raw') }}
    WHERE payment_id IS NOT NULL
)
SELECT
    p.payment_id,
    p.order_id,
    p.payment_token_sha,
    p.settlement_date,
    ROUND(COALESCE(p.settled_amount_usd, o.net_amount_usd), 2) AS settled_amount_usd
FROM raw_payments AS p
INNER JOIN completed_orders AS o
    ON p.order_id = o.order_id
WHERE p.rn = 1
