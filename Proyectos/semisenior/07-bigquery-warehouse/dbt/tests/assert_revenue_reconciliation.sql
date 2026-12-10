-- Test singular de dbt: reconcilia los ingresos completados entre fct_orders y mart_daily_kpis.
-- Si la diferencia absoluta supera 0.01 USD, el test falla devolviendo la fila discrepante.
WITH fact_totals AS (
    SELECT ROUND(COALESCE(SUM(net_amount), 0.0), 2) AS fact_completed_revenue
    FROM {{ ref('fct_orders') }}
    WHERE status = 'completed'
),
mart_totals AS (
    SELECT ROUND(COALESCE(SUM(completed_revenue), 0.0), 2) AS mart_completed_revenue
    FROM {{ ref('mart_daily_kpis') }}
)
SELECT
    f.fact_completed_revenue,
    m.mart_completed_revenue,
    ABS(f.fact_completed_revenue - m.mart_completed_revenue) AS revenue_diff
FROM fact_totals AS f
CROSS JOIN mart_totals AS m
WHERE ABS(f.fact_completed_revenue - m.mart_completed_revenue) > 0.01
