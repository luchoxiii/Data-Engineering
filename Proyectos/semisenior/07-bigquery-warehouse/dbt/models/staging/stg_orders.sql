{{
    config(
        materialized = "view",
        tags = ["staging"]
    )
}}

WITH source_orders AS (
    SELECT
        UPPER(TRIM(CAST(order_id AS STRING))) AS order_id,
        COALESCE(
            SAFE_CAST(order_date AS DATE),
            SAFE.PARSE_DATE('%Y-%m-%d', TRIM(CAST(order_date AS STRING)))
        ) AS order_date,
        UPPER(TRIM(CAST(customer_id AS STRING))) AS customer_id,
        UPPER(TRIM(CAST(product_id AS STRING))) AS product_id,
        LOWER(TRIM(CAST(channel AS STRING))) AS channel,
        LOWER(TRIM(CAST(status AS STRING))) AS status,
        SAFE_CAST(quantity AS INT64) AS quantity,
        SAFE_CAST(unit_price AS FLOAT64) AS unit_price,
        CASE
            WHEN discount_pct IS NULL OR TRIM(CAST(discount_pct AS STRING)) = '' THEN 0.0
            ELSE SAFE_CAST(discount_pct AS FLOAT64)
        END AS discount_pct,
        COALESCE(
            SAFE_CAST(updated_at AS TIMESTAMP),
            SAFE.PARSE_TIMESTAMP('%Y-%m-%dT%H:%M:%E*SZ', TRIM(CAST(updated_at AS STRING))),
            SAFE.PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%E*S%Ez', TRIM(CAST(updated_at AS STRING)))
        ) AS updated_at
    FROM {{ source('raw_retail', 'raw_orders') }}
    WHERE order_id IS NOT NULL
      AND TRIM(CAST(order_id AS STRING)) != ''
),

filtered AS (
    SELECT
        order_id,
        order_date,
        customer_id,
        product_id,
        channel,
        status,
        quantity,
        ROUND(unit_price, 2) AS unit_price,
        ROUND(discount_pct, 2) AS discount_pct,
        updated_at
    FROM source_orders
    WHERE order_date IS NOT NULL
      AND updated_at IS NOT NULL
      AND quantity IS NOT NULL
      AND quantity > 0
      AND unit_price IS NOT NULL
      AND NOT IS_NAN(unit_price)
      AND NOT IS_INF(unit_price)
      AND unit_price > 0
      AND discount_pct IS NOT NULL
      AND NOT IS_NAN(discount_pct)
      AND NOT IS_INF(discount_pct)
      AND discount_pct >= 0.0
      AND discount_pct <= 100.0
      AND channel IN ('web', 'mobile', 'store')
      AND status IN ('completed', 'pending', 'cancelled')
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY updated_at DESC
    ) = 1
)

SELECT
    order_id,
    order_date,
    customer_id,
    product_id,
    channel,
    status,
    quantity,
    unit_price,
    discount_pct,
    updated_at
FROM filtered
