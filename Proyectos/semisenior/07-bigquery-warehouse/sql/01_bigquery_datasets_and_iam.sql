-- 01_bigquery_datasets_and_iam.sql
-- Inicialización idempotente de datasets gobernados (labels + retención GDPR 90d),
-- tablas base raw_retail (tolerantes STRING) y controles IAM de privilegios mínimos en BigQuery.
-- Seguro para ejecutar ANTES de `dbt run` (la vista enmascarada `vw_customer_ltv_masked`
-- se materializa en el DAG dbt después de `mart_customer_ltv`, evitando errores Not Found).
-- Reemplazar `<PROJECT_ID>`, `<BQ_LOCATION>` (ej. US, EU, southamerica-east1) y `<SERVICE_ACCOUNT_EMAIL>`.

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.raw_retail`
OPTIONS (
    location = '<BQ_LOCATION>',
    default_table_expiration_days = 90,
    description = 'Zona Raw cargada desde Cloud Storage (contiene PII directa; retención acotada a 90 días).',
    labels = [
        ('owner', 'data-platform-team'),
        ('domain', 'retail'),
        ('classification', 'restricted_pii')
    ]
);

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.staging_retail`
OPTIONS (
    location = '<BQ_LOCATION>',
    description = 'Vistas staging e intermediate gestionadas por dbt (PII pseudonimizada con SHA-256).',
    labels = [
        ('owner', 'data-platform-team'),
        ('domain', 'retail'),
        ('classification', 'confidential_pseudonymized')
    ]
);

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.marts_retail`
OPTIONS (
    location = '<BQ_LOCATION>',
    description = 'Data Marts dimensionales y vista enmascarada vw_customer_ltv_masked gestionados por dbt.',
    labels = [
        ('owner', 'analytics-engineering'),
        ('domain', 'retail'),
        ('classification', 'internal_analytics')
    ]
);

-- Tablas crudas base en raw_retail (todas STRING para tolerar filas corruptas filtradas en dbt staging)
CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.raw_retail.raw_customers` (
    customer_id STRING,
    full_name STRING,
    email STRING,
    country STRING,
    segment STRING,
    signup_date STRING
)
OPTIONS (
    description = 'Maestro crudo de clientes cargado desde GCS (PII email seudonimizada en stg_customers).',
    labels = [('classification', 'restricted_pii')]
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.raw_retail.raw_products` (
    product_id STRING,
    product_name STRING,
    category STRING,
    brand STRING,
    unit_cost STRING,
    list_price STRING
)
OPTIONS (
    description = 'Catálogo crudo de productos cargado desde GCS.',
    labels = [('classification', 'internal')]
);

CREATE TABLE IF NOT EXISTS `<PROJECT_ID>.raw_retail.raw_orders` (
    order_id STRING,
    order_date STRING,
    customer_id STRING,
    product_id STRING,
    channel STRING,
    status STRING,
    quantity STRING,
    unit_price STRING,
    discount_pct STRING,
    updated_at STRING
)
OPTIONS (
    description = 'Lotes crudos de pedidos cargados desde GCS.',
    labels = [('classification', 'internal')]
);

-- =============================================================================
-- Privilegios mínimos acotados por dataset (OWASP A01 / Least Privilege)
-- Nota empresarial PII: vincular Policy Tags de Dataplex + BigQuery Data Policies
-- sobre `raw_retail.raw_customers.email` y `marts_retail.dim_customers.full_name`;
-- para BI / Looker Studio consumir `marts_retail.vw_customer_ltv_masked` (creada por dbt).
-- =============================================================================
-- 1. Service Account de dbt: lectura en raw_retail, escritura en staging_retail y marts_retail.
GRANT `roles/bigquery.dataViewer`
ON SCHEMA `<PROJECT_ID>.raw_retail`
TO 'serviceAccount:<SERVICE_ACCOUNT_EMAIL>';

GRANT `roles/bigquery.dataEditor`
ON SCHEMA `<PROJECT_ID>.staging_retail`
TO 'serviceAccount:<SERVICE_ACCOUNT_EMAIL>';

GRANT `roles/bigquery.dataEditor`
ON SCHEMA `<PROJECT_ID>.marts_retail`
TO 'serviceAccount:<SERVICE_ACCOUNT_EMAIL>';

-- 2. Analistas / Looker Studio: acceso granular SOLO a tablas libres de PII directa y a la vista enmascarada.
--    Nunca se concede dataViewer a nivel de schema completo sobre marts_retail (excluye dim_customers.full_name y mart_customer_ltv.full_name).
--    Ejecutar estos GRANT granulares inmediatamente después del primer `dbt run`.
GRANT `roles/bigquery.dataViewer`
ON TABLE `<PROJECT_ID>.marts_retail.dim_products`
TO 'group:bi-analysts@example.com';

GRANT `roles/bigquery.dataViewer`
ON TABLE `<PROJECT_ID>.marts_retail.fct_orders`
TO 'group:bi-analysts@example.com';

GRANT `roles/bigquery.dataViewer`
ON TABLE `<PROJECT_ID>.marts_retail.mart_daily_kpis`
TO 'group:bi-analysts@example.com';

GRANT `roles/bigquery.dataViewer`
ON VIEW `<PROJECT_ID>.marts_retail.vw_customer_ltv_masked`
TO 'group:bi-analysts@example.com';

-- 3. Auditoría de Gobernanza: metadatos de solo lectura para revisión de linaje y políticas.
GRANT `roles/bigquery.metadataViewer`
ON SCHEMA `<PROJECT_ID>.raw_retail`
TO 'group:data-governance-auditors@example.com';
