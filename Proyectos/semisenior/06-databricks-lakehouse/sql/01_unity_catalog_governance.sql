-- =============================================================================
-- 01_unity_catalog_governance.sql
-- Gobernanza de Datos Multi-Cloud en Databricks Unity Catalog
-- Compatible con Azure Databricks, AWS Databricks y GCP Databricks (DBR 15.4 LTS+ / Serverless).
--
-- NOTA MULTI-CLOUD SOBRE MANAGED LOCATION:
-- Si tu metastore de Unity Catalog no tiene almacenamiento raíz por defecto (estándar en workspaces
-- modernos de Azure, AWS y GCP), añadí `MANAGED LOCATION` al CREATE CATALOG apuntando a una
-- External Location ya registrada:
--   * Azure: MANAGED LOCATION 'abfss://lakehouse@<storage-account>.dfs.core.windows.net/retail_lakehouse_dev'
--   * AWS:   MANAGED LOCATION 's3://<s3-bucket>/retail_lakehouse_dev'   (Unity Catalog exige s3://, NO s3a://)
--   * GCP:   MANAGED LOCATION 'gs://<gcs-bucket>/retail_lakehouse_dev'
-- =============================================================================

-- 1. Catálogo, esquemas Medallion y Volumes portátiles (idénticos en Azure, AWS y GCP)
CREATE CATALOG IF NOT EXISTS retail_lakehouse_dev
COMMENT 'Lakehouse Medallion Retail gobernado con Unity Catalog y Delta Lake.';

USE CATALOG retail_lakehouse_dev;

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Capa Bronze: datos crudos inmutables (restringido: PII enmascarada dinámicamente).';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Capa Silver: datos validados, deduplicados, ACID MERGE y PII seudonimizada (SHA-256).';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Capa Gold: KPIs agregados listos para BI/SQL Warehouse libres de PII directa.';

-- Volumes administrados de Unity Catalog: abstraen ADLS Gen2 / S3 / GCS sin cambiar el código PySpark
CREATE VOLUME IF NOT EXISTS retail_lakehouse_dev.bronze.landing
COMMENT 'Landing zone administrada por Unity Catalog para CSV crudos de pedidos.';

CREATE VOLUME IF NOT EXISTS retail_lakehouse_dev.bronze.checkpoints
COMMENT 'Checkpoints administrados para Auto Loader (cloudFiles).';

-- 2. Creación idempotente de tablas Delta base (evita TABLE_OR_VIEW_NOT_FOUND al aplicar SET MASK antes del primer Job)
CREATE TABLE IF NOT EXISTS retail_lakehouse_dev.bronze.orders_raw (
    order_id STRING,
    order_date STRING,
    customer_id STRING,
    customer_email STRING,
    product_id STRING,
    category STRING,
    channel STRING,
    region STRING,
    quantity STRING,
    unit_price STRING,
    discount_pct STRING,
    status STRING,
    _source_file STRING,
    _batch_id STRING,
    _ingested_at TIMESTAMP
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'data_classification' = 'restricted_pii'
);

CREATE TABLE IF NOT EXISTS retail_lakehouse_dev.silver.orders (
    order_id STRING NOT NULL,
    order_date DATE NOT NULL,
    order_year INT NOT NULL,
    order_month INT NOT NULL,
    customer_id STRING NOT NULL,
    customer_email_hash STRING NOT NULL,
    product_id STRING NOT NULL,
    category STRING NOT NULL,
    channel STRING NOT NULL,
    region STRING NOT NULL,
    quantity INT NOT NULL,
    unit_price DECIMAL(12, 2) NOT NULL,
    discount_pct DECIMAL(5, 2) NOT NULL,
    gross_amount DECIMAL(14, 2) NOT NULL,
    net_amount DECIMAL(14, 2) NOT NULL,
    status STRING NOT NULL,
    _source_file STRING NOT NULL,
    _processed_at TIMESTAMP NOT NULL
)
USING DELTA
PARTITIONED BY (order_year, order_month)
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'data_classification' = 'confidential_pseudonymized'
);

CREATE TABLE IF NOT EXISTS retail_lakehouse_dev.silver.orders_quarantine (
    _quarantine_key STRING NOT NULL,
    order_id STRING,
    order_date STRING,
    customer_id STRING,
    customer_email_masked STRING,
    product_id STRING,
    category STRING,
    channel STRING,
    region STRING,
    quantity STRING,
    unit_price STRING,
    discount_pct STRING,
    status STRING,
    rejection_reason STRING NOT NULL,
    _source_file STRING,
    _batch_id STRING,
    _quarantined_at TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.logRetentionDuration' = 'interval 30 days',
    'delta.deletedFileRetentionDuration' = 'interval 7 days',
    'data_classification' = 'restricted_quarantine'
);

CREATE TABLE IF NOT EXISTS retail_lakehouse_dev.gold.daily_sales_summary (
    order_date DATE NOT NULL,
    region STRING NOT NULL,
    total_orders BIGINT NOT NULL,
    total_units BIGINT NOT NULL,
    net_revenue DECIMAL(16, 2) NOT NULL,
    avg_order_value DECIMAL(14, 2) NOT NULL,
    _gold_updated_at TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'data_classification' = 'internal_analytics'
);

CREATE TABLE IF NOT EXISTS retail_lakehouse_dev.gold.category_performance (
    category STRING NOT NULL,
    channel STRING NOT NULL,
    total_orders BIGINT NOT NULL,
    total_units BIGINT NOT NULL,
    net_revenue DECIMAL(16, 2) NOT NULL,
    avg_discount_pct DECIMAL(6, 2) NOT NULL,
    _gold_updated_at TIMESTAMP NOT NULL
)
USING DELTA
TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'data_classification' = 'internal_analytics'
);

-- 3. Etiquetado de gobernanza (Unity Catalog Tags — clasificación, ownership y retención)
ALTER CATALOG retail_lakehouse_dev
SET TAGS ('owner' = 'data-platform-team', 'domain' = 'retail', 'environment' = 'dev');

ALTER SCHEMA retail_lakehouse_dev.bronze
SET TAGS ('data_steward' = 'privacy-governance', 'classification' = 'restricted_pii', 'retention_days' = '90');

ALTER SCHEMA retail_lakehouse_dev.silver
SET TAGS ('data_steward' = 'data-engineering', 'classification' = 'confidential_pseudonymized', 'retention_days' = '365');

ALTER SCHEMA retail_lakehouse_dev.gold
SET TAGS ('data_steward' = 'analytics-engineering', 'classification' = 'internal_analytics', 'retention_days' = '730');

-- 4. Funciones de Enmascaramiento Dinámico de PII (Column-Level Security)
-- 4a. Enmascaramiento de correo en claro en Bronze:
--     Solo `privacy_officer` (auditoría) y `etl_service_principals` (cómputo de SHA-256 hacia Silver)
--     leen el email original; usuarios humanos en `data_engineers`/`data_analysts` siempre lo ven enmascarado.
CREATE OR REPLACE FUNCTION retail_lakehouse_dev.bronze.mask_raw_email(email STRING)
RETURNS STRING
RETURN CASE
    WHEN email IS NULL THEN NULL
    WHEN is_account_group_member('privacy_officer') OR is_account_group_member('etl_service_principals') THEN email
    ELSE CONCAT('***@', COALESCE(SPLIT(email, '@')[1], 'redacted.local'))
END;

-- 4b. Enmascaramiento de hash PII en Silver: visible para `privacy_officer`, `etl_service_principals` y `data_engineers`
CREATE OR REPLACE FUNCTION retail_lakehouse_dev.silver.mask_email_hash(email_hash STRING)
RETURNS STRING
RETURN CASE
    WHEN email_hash IS NULL THEN NULL
    WHEN is_account_group_member('privacy_officer')
      OR is_account_group_member('etl_service_principals')
      OR is_account_group_member('data_engineers') THEN email_hash
    ELSE CONCAT(SUBSTRING(email_hash, 1, 8), '***MASKED***')
END;

-- 5. Aplicación OBLIGATORIA de máscaras a las columnas PII (idempotente tras CREATE TABLE IF NOT EXISTS)
ALTER TABLE retail_lakehouse_dev.bronze.orders_raw
ALTER COLUMN customer_email SET MASK retail_lakehouse_dev.bronze.mask_raw_email;

ALTER TABLE retail_lakehouse_dev.silver.orders
ALTER COLUMN customer_email_hash SET MASK retail_lakehouse_dev.silver.mask_email_hash;

-- 6. RBAC con Privilegios Mínimos (Separación estricta de funciones)
-- 6a. Service Principals del Job ETL automatizado (Azure Entra SP / AWS IAM-linked SP / GCP SA-linked SP)
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.bronze TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.silver TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.gold TO `etl_service_principals`;
GRANT READ VOLUME ON VOLUME retail_lakehouse_dev.bronze.landing TO `etl_service_principals`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME retail_lakehouse_dev.bronze.checkpoints TO `etl_service_principals`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.bronze.mask_raw_email TO `etl_service_principals`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.silver.mask_email_hash TO `etl_service_principals`;

-- 6b. Oficial de privacidad: auditoría PII controlada en Bronze y Silver
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `privacy_officer`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.bronze TO `privacy_officer`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.silver TO `privacy_officer`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.bronze.mask_raw_email TO `privacy_officer`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.silver.mask_email_hash TO `privacy_officer`;

-- 6c. Ingenieros de Datos humanos: operación Medallion viendo Bronze enmascarado
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.bronze TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.silver TO `data_engineers`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE ON SCHEMA retail_lakehouse_dev.gold TO `data_engineers`;
GRANT READ VOLUME, WRITE VOLUME ON VOLUME retail_lakehouse_dev.bronze.landing TO `data_engineers`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.bronze.mask_raw_email TO `data_engineers`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.silver.mask_email_hash TO `data_engineers`;

-- 6d. Analistas de Datos: solo lectura en Silver (con hash PII enmascarado) y Gold (sin acceso a Bronze)
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.silver TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.gold TO `data_analysts`;
GRANT EXECUTE ON FUNCTION retail_lakehouse_dev.silver.mask_email_hash TO `data_analysts`;

-- 6e. Service Principal de BI (Power BI / Tableau / Looker / Databricks SQL): lectura exclusiva en Gold
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `bi_service_principal`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.gold TO `bi_service_principal`;
