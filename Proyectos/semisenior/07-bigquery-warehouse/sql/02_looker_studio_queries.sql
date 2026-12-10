-- 02_looker_studio_queries.sql
-- Consultas analíticas optimizadas para Looker Studio sobre marts_retail (BigQuery Standard SQL).
-- Optimizaciones aplicadas: column pruning, predicate pushdown sobre columna particionada order_date y SAFE_DIVIDE.

-- 1. Evolución diaria de ingresos, margen y ticket promedio (aprovecha partición order_date)
SELECT
    order_date,
    SUM(completed_orders) AS completed_orders,
    ROUND(SUM(completed_revenue), 2) AS completed_revenue,
    ROUND(SUM(completed_margin), 2) AS completed_margin,
    COALESCE(ROUND(SAFE_DIVIDE(SUM(completed_margin), SUM(completed_revenue)) * 100.0, 2), 0.0) AS margin_pct,
    COALESCE(ROUND(SAFE_DIVIDE(SUM(completed_revenue), SUM(completed_orders)), 2), 0.0) AS avg_order_value
FROM `<PROJECT_ID>.marts_retail.mart_daily_kpis`
WHERE order_date BETWEEN DATE('2025-01-01') AND DATE('2025-12-31')
GROUP BY order_date
ORDER BY order_date;

-- 2. Rendimiento por canal y categoría (aprovecha clustering channel, category)
SELECT
    channel,
    category,
    SUM(completed_orders) AS completed_orders,
    SUM(completed_units) AS completed_units,
    ROUND(SUM(completed_revenue), 2) AS completed_revenue,
    ROUND(SUM(completed_margin), 2) AS completed_margin,
    COALESCE(ROUND(SAFE_DIVIDE(SUM(completed_margin), SUM(completed_revenue)) * 100.0, 2), 0.0) AS margin_pct
FROM `<PROJECT_ID>.marts_retail.mart_daily_kpis`
WHERE order_date >= DATE('2025-01-01')
GROUP BY channel, category
ORDER BY completed_revenue DESC;

-- 3. Top clientes por Lifetime Value (LTV) y segmento sin exposición directa de PII (vista autorizada)
SELECT
    customer_id,
    customer_display_masked,
    country,
    segment,
    completed_orders,
    lifetime_revenue,
    lifetime_margin,
    avg_ticket,
    first_order_date,
    last_order_date
FROM `<PROJECT_ID>.marts_retail.vw_customer_ltv_masked`
WHERE completed_orders > 0
ORDER BY lifetime_revenue DESC
LIMIT 20;

-- 4. Crecimiento mensual (MoM) de ingresos con función de ventana (subexpresión factorizada)
WITH monthly AS (
    SELECT
        DATE_TRUNC(order_date, MONTH) AS order_month,
        ROUND(SUM(completed_revenue), 2) AS monthly_revenue,
        ROUND(SUM(completed_margin), 2) AS monthly_margin
    FROM `<PROJECT_ID>.marts_retail.mart_daily_kpis`
    WHERE order_date >= DATE('2025-01-01')
    GROUP BY order_month
),
with_prev AS (
    SELECT
        order_month,
        monthly_revenue,
        monthly_margin,
        LAG(monthly_revenue) OVER (ORDER BY order_month) AS prev_month_revenue
    FROM monthly
)
SELECT
    order_month,
    monthly_revenue,
    monthly_margin,
    prev_month_revenue,
    COALESCE(
        ROUND(SAFE_DIVIDE(monthly_revenue - prev_month_revenue, prev_month_revenue) * 100.0, 2),
        0.0
    ) AS mom_growth_pct
FROM with_prev
ORDER BY order_month;
