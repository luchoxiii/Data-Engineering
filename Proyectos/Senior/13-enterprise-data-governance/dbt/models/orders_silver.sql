{{ config(materialized='table', tags=['silver', 'pseudonymized']) }}

WITH customers AS (
    SELECT
        UPPER(TRIM(customer_id)) AS customer_id,
        ENCODE(SHA256(CONVERT_TO(LOWER(TRIM(customer_email)), 'UTF8')), 'hex') AS customer_email_sha,
        UPPER(TRIM(region)) AS customer_region
    FROM {{ source('bronze', 'crm_customers_raw') }}
    WHERE customer_id IS NOT NULL
),
dedup_orders AS (
    SELECT
        TRIM(o.order_id) AS order_id,
        UPPER(TRIM(o.customer_id)) AS customer_id,
        COALESCE(UPPER(TRIM(o.region)), c.customer_region) AS region,
        CAST(o.order_date AS DATE) AS order_date,
        ROUND(CAST(o.net_amount_usd AS NUMERIC), 2) AS net_amount_usd,
        LOWER(TRIM(o.status)) AS status,
        c.customer_email_sha,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(o.order_id)
            ORDER BY CAST(o.order_date AS DATE) DESC
        ) AS rn
    FROM {{ source('bronze', 'orders_raw') }} AS o
    INNER JOIN customers AS c
        ON UPPER(TRIM(o.customer_id)) = c.customer_id
    WHERE o.order_id IS NOT NULL
      AND LOWER(TRIM(o.status)) IN ('completed', 'cancelled')
)
SELECT
    order_id,
    customer_id,
    customer_email_sha,
    region,
    order_date,
    net_amount_usd,
    status
FROM dedup_orders
WHERE rn = 1
