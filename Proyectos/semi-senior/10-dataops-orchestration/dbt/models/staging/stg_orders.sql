{{ config(materialized='view') }}

WITH source_data AS (
    SELECT
        TRIM(UPPER(order_id)) AS order_id,
        order_date,
        TRIM(UPPER(customer_id)) AS customer_id,
        customer_email_sha,
        TRIM(UPPER(store_id)) AS store_id,
        TRIM(UPPER(region)) AS region,
        TRIM(LOWER(category)) AS category,
        quantity,
        unit_price,
        discount_pct,
        gross_amount,
        net_amount,
        TRIM(LOWER(status)) AS status,
        logical_date,
        ingested_utc,
        ROW_NUMBER() OVER (
            PARTITION BY TRIM(UPPER(order_id))
            ORDER BY ingested_utc DESC
        ) AS rn
    FROM {{ source('raw_retail', 'orders_landing') }}
    WHERE order_id IS NOT NULL
      AND quantity > 0
      AND unit_price > 0
      AND discount_pct BETWEEN 0 AND 100
)

SELECT
    order_id,
    order_date,
    customer_id,
    customer_email_sha,
    store_id,
    region,
    category,
    quantity,
    unit_price,
    discount_pct,
    gross_amount,
    net_amount,
    status,
    logical_date,
    ingested_utc
FROM source_data
WHERE rn = 1
