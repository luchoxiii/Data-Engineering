-- Test singular dbt: garantiza unicidad del grano compuesto (order_date, region, category) en mart_daily_sales.
SELECT
    order_date,
    region,
    category,
    COUNT(*) AS duplicate_rows
FROM {{ ref('mart_daily_sales') }}
GROUP BY order_date, region, category
HAVING COUNT(*) > 1
