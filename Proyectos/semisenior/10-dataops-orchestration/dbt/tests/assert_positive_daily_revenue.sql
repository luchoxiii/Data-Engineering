-- Test singular dbt: ningún registro del mart diario puede tener ingresos netos negativos
-- ni órdenes completadas negativas.
SELECT
    order_date,
    region,
    category,
    completed_orders,
    net_revenue
FROM {{ ref('mart_daily_sales') }}
WHERE net_revenue < 0
   OR completed_orders < 0
   OR gross_revenue < net_revenue
