-- ============================================================================
-- Consultas analíticas de ejemplo en BigQuery (02-gcp-data-lake)
-- Reemplazar `${GCP_PROJECT_ID}` antes de ejecutar.
-- ============================================================================

-- 1. Ingresos y volumen mensual por categoría (aprovecha particionamiento y clustering)
SELECT
  order_year,
  order_month,
  category,
  COUNT(*)                     AS total_orders,
  SUM(quantity)                AS total_units,
  ROUND(SUM(total_amount), 2)  AS revenue_usd,
  ROUND(AVG(total_amount), 2)  AS avg_order_value_usd
FROM `${GCP_PROJECT_ID}.retail_datalake.orders_processed`
WHERE order_date BETWEEN DATE '2025-01-01' AND DATE '2025-12-31'
GROUP BY order_year, order_month, category
ORDER BY order_year, order_month, revenue_usd DESC;

-- 2. Comparativa por canal de venta (web, mobile, store)
SELECT
  channel,
  COUNT(DISTINCT customer_id)  AS unique_customers,
  COUNT(*)                     AS orders,
  ROUND(SUM(total_amount), 2)  AS total_revenue_usd,
  ROUND(100.0 * SUM(total_amount) / SUM(SUM(total_amount)) OVER (), 2) AS revenue_share_pct
FROM `${GCP_PROJECT_ID}.retail_datalake.orders_processed`
GROUP BY channel
ORDER BY total_revenue_usd DESC;

-- 3. Trazabilidad por formato de origen (CSV vs JSON)
SELECT
  source_format,
  source_file,
  COUNT(*)                     AS rows_loaded,
  MIN(order_date)              AS min_order_date,
  MAX(order_date)              AS max_order_date
FROM `${GCP_PROJECT_ID}.retail_datalake.orders_processed`
GROUP BY source_format, source_file
ORDER BY source_format, source_file;

-- 4. Consulta directa sobre la tabla externa (Parquet en Cloud Storage)
SELECT
  category,
  order_year,
  order_month,
  COUNT(*)                     AS orders_in_gcs,
  ROUND(SUM(total_amount), 2)  AS revenue_in_gcs
FROM `${GCP_PROJECT_ID}.retail_datalake.orders_external`
GROUP BY category, order_year, order_month
ORDER BY order_year, order_month, category;
