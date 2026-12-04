-- ============================================================================
-- Consultas SQL Analíticas, Time Travel y Auditoría Delta Lake (Databricks SQL)
-- ============================================================================

-- 1. Rendimiento de ventas diarias por región (Capa Gold)
SELECT
    order_date,
    region,
    total_orders,
    total_units,
    ROUND(net_revenue, 2) AS net_revenue,
    ROUND(avg_order_value, 2) AS avg_order_value
FROM retail_lakehouse_dev.gold.daily_sales_summary
ORDER BY order_date DESC, net_revenue DESC;

-- 2. Rendimiento por categoría y canal (Capa Gold)
SELECT
    category,
    channel,
    total_orders,
    ROUND(net_revenue, 2) AS net_revenue,
    ROUND(avg_discount_pct, 2) AS avg_discount_pct
FROM retail_lakehouse_dev.gold.category_performance
ORDER BY net_revenue DESC;

-- 3. Auditoría transaccional ACID e historial de versiones (Delta Log)
DESCRIBE HISTORY retail_lakehouse_dev.silver.orders;

-- 4. Consulta Time Travel comparando versión actual vs versión 0
SELECT 'v0' AS version_tag, COUNT(*) AS rows_cnt, ROUND(SUM(net_amount), 2) AS net_rev
FROM retail_lakehouse_dev.silver.orders VERSION AS OF 0
UNION ALL
SELECT 'latest' AS version_tag, COUNT(*) AS rows_cnt, ROUND(SUM(net_amount), 2) AS net_rev
FROM retail_lakehouse_dev.silver.orders;

-- 5. Optimización física (Compaction + Z-ORDER) y retención segura (VACUUM >= 168h)
OPTIMIZE retail_lakehouse_dev.silver.orders ZORDER BY (customer_id, category);
VACUUM retail_lakehouse_dev.silver.orders RETAIN 168 HOURS;
