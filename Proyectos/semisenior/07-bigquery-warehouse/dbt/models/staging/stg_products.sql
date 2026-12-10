{{
    config(
        materialized = "view",
        tags = ["staging"]
    )
}}

WITH source_products AS (
    SELECT
        UPPER(TRIM(CAST(product_id AS STRING))) AS product_id,
        TRIM(CAST(product_name AS STRING)) AS product_name,
        TRIM(CAST(category AS STRING)) AS category,
        TRIM(CAST(brand AS STRING)) AS brand,
        SAFE_CAST(unit_cost AS FLOAT64) AS unit_cost,
        SAFE_CAST(list_price AS FLOAT64) AS list_price
    FROM {{ source('raw_retail', 'raw_products') }}
    WHERE product_id IS NOT NULL
      AND TRIM(CAST(product_id AS STRING)) != ''
),

validated AS (
    SELECT
        product_id,
        COALESCE(NULLIF(product_name, ''), 'Unnamed') AS product_name,
        COALESCE(NULLIF(category, ''), 'Uncategorized') AS category,
        COALESCE(NULLIF(brand, ''), 'Generic') AS brand,
        ROUND(unit_cost, 2) AS unit_cost,
        ROUND(list_price, 2) AS list_price
    FROM source_products
    WHERE unit_cost IS NOT NULL
      AND NOT IS_NAN(unit_cost)
      AND NOT IS_INF(unit_cost)
      AND unit_cost > 0
      AND list_price IS NOT NULL
      AND NOT IS_NAN(list_price)
      AND NOT IS_INF(list_price)
      AND list_price >= unit_cost
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY product_id
        ORDER BY list_price DESC
    ) = 1
)

SELECT
    product_id,
    product_name,
    category,
    brand,
    unit_cost,
    list_price
FROM validated
