-- ============================================================================
-- Consultas analíticas de ejemplo sobre retail.sales y retail.etl_runs
-- ============================================================================

-- 1. Resumen general de ventas por mes
SELECT
    DATE_TRUNC('month', sale_date)::DATE AS mes,
    COUNT(*)                             AS transacciones,
    SUM(quantity)                        AS unidades_vendidas,
    ROUND(SUM(total_amount), 2)          AS facturacion_total,
    ROUND(AVG(total_amount), 2)          AS ticket_promedio
FROM retail.sales
GROUP BY 1
ORDER BY 1;

-- 2. Facturación y margen de descuento por categoría
SELECT
    category,
    COUNT(*)                        AS transacciones,
    SUM(quantity)                   AS unidades,
    ROUND(SUM(total_amount), 2)     AS ingresos_netos,
    ROUND(AVG(discount_pct), 2)     AS descuento_promedio_pct
FROM retail.sales
GROUP BY category
ORDER BY ingresos_netos DESC;

-- 3. Desempeño por sucursal (store_id)
SELECT
    store_id,
    COUNT(DISTINCT customer_id)     AS clientes_unicos,
    COUNT(*)                        AS transacciones,
    ROUND(SUM(total_amount), 2)     AS facturacion_total,
    ROUND(AVG(total_amount), 2)     AS ticket_promedio
FROM retail.sales
GROUP BY store_id
ORDER BY facturacion_total DESC;

-- 4. Top 5 productos por ingresos
SELECT
    product_id,
    product_name,
    category,
    SUM(quantity)                   AS unidades_vendidas,
    ROUND(SUM(total_amount), 2)     AS ingresos_totales
FROM retail.sales
GROUP BY product_id, product_name, category
ORDER BY ingresos_totales DESC
LIMIT 5;

-- 5. Distribución por método de pago
SELECT
    payment_method,
    COUNT(*)                        AS transacciones,
    ROUND(SUM(total_amount), 2)     AS monto_total,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS porcentaje_tx
FROM retail.sales
GROUP BY payment_method
ORDER BY monto_total DESC;

-- 6. Auditoría de las últimas ejecuciones del pipeline
SELECT
    run_id,
    status,
    started_at,
    files_processed,
    rows_read,
    rows_valid,
    rows_quarantined,
    rows_duplicates,
    rows_loaded,
    duration_seconds
FROM retail.etl_runs
ORDER BY started_at DESC
LIMIT 10;
