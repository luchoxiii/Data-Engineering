{{
    config(
        materialized = "table",
        cluster_by = ["category", "brand"],
        tags = ["marts", "dimensions"]
    )
}}

WITH products AS (
    SELECT
        product_id,
        product_name,
        category,
        brand,
        unit_cost,
        list_price
    FROM {{ ref('stg_products') }}
)

SELECT
    {{ generate_surrogate_key(['product_id']) }} AS product_sk,
    product_id,
    product_name,
    category,
    brand,
    unit_cost,
    list_price,
    ROUND(SAFE_DIVIDE(list_price - unit_cost, list_price) * 100.0, 2) AS list_margin_pct
FROM products
