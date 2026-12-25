-- Databricks Unity Catalog: Gobierno, Etiquetas de Clasificación, Dynamic Masking y RBAC Least-Privilege
-- Cero credenciales embebidas; ejecutar con identidad federada de Databricks Workspace (OAuth/Managed Identity).

CREATE CATALOG IF NOT EXISTS enterprise_prod_catalog;
CREATE SCHEMA IF NOT EXISTS enterprise_prod_catalog.bronze;
CREATE SCHEMA IF NOT EXISTS enterprise_prod_catalog.silver;
CREATE SCHEMA IF NOT EXISTS enterprise_prod_catalog.gold;

-- Tablas base idempotentes (evita TABLE_OR_VIEW_NOT_FOUND en primer despliegue antes de SET MASK / SET TAGS)
CREATE TABLE IF NOT EXISTS enterprise_prod_catalog.bronze.crm_customers_raw (
    customer_id    STRING NOT NULL,
    full_name      STRING,
    customer_email STRING,
    phone_number   STRING,
    country        STRING,
    created_date   DATE
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS enterprise_prod_catalog.silver.orders_silver (
    order_id           STRING NOT NULL,
    order_date         DATE,
    customer_id        STRING,
    customer_email_sha STRING,
    region             STRING,
    net_amount_usd     DOUBLE,
    status             STRING
) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');

CREATE TABLE IF NOT EXISTS enterprise_prod_catalog.gold.payments_ledger_gold (
    payment_id      STRING NOT NULL,
    order_id        STRING,
    settlement_date DATE,
    amount_usd      DOUBLE,
    payment_status  STRING
) USING DELTA;

CREATE TABLE IF NOT EXISTS enterprise_prod_catalog.gold.executive_revenue_mart (
    report_date       DATE NOT NULL,
    region            STRING,
    total_orders      BIGINT,
    net_revenue_usd   DOUBLE
) USING DELTA;

-- Funciones de enmascaramiento dinámico de PII (OWASP A02 / GDPR) ANSI-safe
-- Permite lectura sin máscara únicamente a privacy_officer y etl_service_principals (evita colisiones SHA-256 en Silver)
CREATE OR REPLACE FUNCTION enterprise_prod_catalog.bronze.mask_pii_email(email STRING)
RETURNS STRING
RETURN CASE
    WHEN email IS NULL THEN NULL
    WHEN is_account_group_member('privacy_officer')
      OR is_account_group_member('etl_service_principals') THEN email
    WHEN CONTAINS(email, '@') THEN CONCAT(
        COALESCE(NULLIF(LEFT(REGEXP_REPLACE(TRIM(email), '^[=+\\-@\\t\\r\\n]+', ''), 2), ''), '*'),
        '***@',
        SUBSTRING_INDEX(TRIM(email), '@', -1)
    )
    ELSE '***'
END;

CREATE OR REPLACE FUNCTION enterprise_prod_catalog.bronze.mask_pii_phone(phone STRING)
RETURNS STRING
RETURN CASE
    WHEN phone IS NULL THEN NULL
    WHEN is_account_group_member('privacy_officer')
      OR is_account_group_member('etl_service_principals') THEN phone
    WHEN LENGTH(TRIM(phone)) <= 4 THEN '****'
    ELSE CONCAT('***', RIGHT(TRIM(phone), 4))
END;

-- Aplicación de masking en TODAS las columnas PII declaradas en catalog/datasets_inventory.yaml
ALTER TABLE enterprise_prod_catalog.bronze.crm_customers_raw
ALTER COLUMN customer_email SET MASK enterprise_prod_catalog.bronze.mask_pii_email;

ALTER TABLE enterprise_prod_catalog.bronze.crm_customers_raw
ALTER COLUMN phone_number SET MASK enterprise_prod_catalog.bronze.mask_pii_phone;

-- Etiquetas de clasificación, retención y ownership en las 4 tablas del catálogo
ALTER TABLE enterprise_prod_catalog.bronze.crm_customers_raw
SET TAGS ('classification' = 'RESTRICTED_PII', 'retention_days' = '365', 'owner' = 'vp-customer-data');

ALTER TABLE enterprise_prod_catalog.silver.orders_silver
SET TAGS ('classification' = 'CONFIDENTIAL', 'retention_days' = '1095', 'owner' = 'head-commerce-data');

ALTER TABLE enterprise_prod_catalog.gold.payments_ledger_gold
SET TAGS ('classification' = 'CONFIDENTIAL', 'retention_days' = '2555', 'owner' = 'cfo-data-office');

ALTER TABLE enterprise_prod_catalog.gold.executive_revenue_mart
SET TAGS ('classification' = 'INTERNAL', 'retention_days' = '1825', 'owner' = 'bi-analytics-lead');

-- Matriz RBAC (Deny-by-Default, alineada con policies/access_matrix.yaml)
-- 1. bi_analyst: solo INTERNAL (executive_revenue_mart)
GRANT USE CATALOG ON CATALOG enterprise_prod_catalog TO `bi_analyst`;
GRANT USE SCHEMA ON SCHEMA enterprise_prod_catalog.gold TO `bi_analyst`;
GRANT SELECT ON TABLE enterprise_prod_catalog.gold.executive_revenue_mart TO `bi_analyst`;

-- 2. data_steward: catálogo + lectura enmascarada en bronze/silver/gold (USE SCHEMA explícito)
GRANT USE CATALOG, BROWSE ON CATALOG enterprise_prod_catalog TO `data_steward`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.bronze TO `data_steward`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.silver TO `data_steward`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.gold TO `data_steward`;

-- 3. data_engineer: ejecución de pipelines con lectura enmascarada en PII
GRANT USE CATALOG ON CATALOG enterprise_prod_catalog TO `data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.bronze TO `data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.silver TO `data_engineer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.gold TO `data_engineer`;

-- 4. etl_service_principals: identidad de servicio automatizada para pseudonimización Bronze -> Silver
GRANT USE CATALOG ON CATALOG enterprise_prod_catalog TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.bronze TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.silver TO `etl_service_principals`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.gold TO `etl_service_principals`;

-- 5. privacy_officer: único rol humano autorizado para unmask PII y purga GDPR
GRANT USE CATALOG, BROWSE ON CATALOG enterprise_prod_catalog TO `privacy_officer`;
GRANT USE SCHEMA, SELECT, MODIFY ON SCHEMA enterprise_prod_catalog.bronze TO `privacy_officer`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.silver TO `privacy_officer`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.gold TO `privacy_officer`;

-- 6. compliance_auditor: solo inspección de metadatos y auditoría sin acceso a RESTRICTED_PII crudo
GRANT USE CATALOG, BROWSE ON CATALOG enterprise_prod_catalog TO `compliance_auditor`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.silver TO `compliance_auditor`;
GRANT USE SCHEMA, SELECT ON SCHEMA enterprise_prod_catalog.gold TO `compliance_auditor`;
