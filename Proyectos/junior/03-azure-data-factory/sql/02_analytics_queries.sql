-- ============================================================================
-- Consultas analíticas y de monitoreo sobre adf.sales_curated y adf.pipeline_runs
-- ============================================================================

-- 1. Ventas agregadas por región y fecha de procesamiento
SELECT
    processing_date,
    region,
    COUNT(*)                AS transacciones,
    SUM(quantity)           AS unidades,
    SUM(total_amount)       AS facturacion_total
FROM adf.sales_curated
GROUP BY processing_date, region
ORDER BY processing_date DESC, facturacion_total DESC;

-- 2. Monitoreo de ejecuciones exitosas y fallidas del pipeline
SELECT
    run_id,
    pipeline_name,
    processing_date,
    status,
    rows_read,
    rows_loaded,
    rows_quarantined,
    started_at_utc,
    finished_at_utc,
    error_message
FROM adf.pipeline_runs
ORDER BY started_at_utc DESC;
