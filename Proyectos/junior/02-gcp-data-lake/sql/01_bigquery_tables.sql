-- ============================================================================
-- DDL de BigQuery para el Data Lake básico en GCP (02-gcp-data-lake)
-- Reemplazar `${GCP_PROJECT_ID}` y `${GCS_BUCKET_NAME}` antes de ejecutar.
-- ============================================================================

-- 1. Dataset analítico
CREATE SCHEMA IF NOT EXISTS `${GCP_PROJECT_ID}.retail_datalake`
OPTIONS (
  description = 'Data Lake básico en GCP: pedidos procesados desde Cloud Storage (Parquet)',
  location = 'US'
);

-- 2. Tabla externa sobre archivos Parquet particionados estilo Hive en GCS
CREATE OR REPLACE EXTERNAL TABLE `${GCP_PROJECT_ID}.retail_datalake.orders_external`
WITH PARTITION COLUMNS (
  category STRING,
  order_year INT64,
  order_month INT64
)
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://${GCS_BUCKET_NAME}/processed/orders/*.parquet'],
  hive_partition_uri_prefix = 'gs://${GCS_BUCKET_NAME}/processed/orders',
  require_hive_partition_filter = false
);

-- 3. Tabla nativa particionada por fecha y clusterizada por categoría y canal
-- (poblada desde Parquet en GCS mediante load_bigquery.py; las columnas de partición Hive
-- `category`, `order_year` y `order_month` son NULLABLE para compatibilidad con Hive AUTO en BigQuery)
CREATE TABLE IF NOT EXISTS `${GCP_PROJECT_ID}.retail_datalake.orders_processed` (
  order_id        STRING    NOT NULL,
  order_date      DATE      NOT NULL,
  customer_id     STRING    NOT NULL,
  product_id      STRING    NOT NULL,
  product_name    STRING    NOT NULL,
  category        STRING,
  channel         STRING    NOT NULL,
  quantity        INT64     NOT NULL,
  unit_price      FLOAT64   NOT NULL,
  total_amount    FLOAT64   NOT NULL,
  currency        STRING    NOT NULL,
  source_format   STRING    NOT NULL,
  source_file     STRING    NOT NULL,
  order_year      INT64,
  order_month     INT64,
  processed_at    TIMESTAMP NOT NULL
)
PARTITION BY order_date
CLUSTER BY category, channel
OPTIONS (
  description = 'Tabla nativa optimizada de pedidos procesados desde zona processed/'
);
