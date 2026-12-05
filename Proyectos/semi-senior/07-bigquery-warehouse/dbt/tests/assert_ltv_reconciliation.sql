-- Test singular de dbt: reconcilia los ingresos acumulados de mart_customer_ltv con fct_orders.
WITH fact_totals AS (
    SELECT ROUND(COALESCE(SUM(net_amount), 0.0), 2) AS fact_completed_revenue
    FROM {{ ref('fct_orders') }}
    WHERE status = 'completed'
),
ltv_totals AS (
    SELECT ROUND(COALESCE(SUM(lifetime_revenue), 0.0), 2) AS ltv_completed_revenue
    FROM {{ ref('mart_customer_ltv') }}
)
SELECT
    f.fact_completed_revenue,
    l.ltv_completed_revenue,
    ABS(f.fact_completed_revenue - l.ltv_completed_revenue) AS revenue_diff
FROM fact_totals AS f
CROSS JOIN ltv_totals AS l
WHERE ABS(f.fact_completed_revenue - l.ltv_completed_revenue) > 0.01
