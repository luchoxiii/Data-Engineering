-- ============================================================================
-- Unity Catalog Governance, Esquemas Medallion, RBAC y Enmascaramiento PII
-- Proyecto: 06-databricks-lakehouse (Azure Databricks + ADLS Gen2 + Delta Lake)
-- ============================================================================

-- 1. Catálogo y esquemas Medallion (con almacenamiento gestionado en External Location)
CREATE CATALOG IF NOT EXISTS retail_lakehouse_dev
COMMENT 'Lakehouse minorista con arquitectura Medallion y gobierno Unity Catalog';

USE CATALOG retail_lakehouse_dev;

CREATE SCHEMA IF NOT EXISTS bronze
COMMENT 'Capa Bronze: datos crudos inmutables tal como llegan de ADLS Gen2';

CREATE SCHEMA IF NOT EXISTS silver
COMMENT 'Capa Silver: datos limpios, deduplicados, con PII seudonimizada y ACID MERGE';

CREATE SCHEMA IF NOT EXISTS gold
COMMENT 'Capa Gold: agregaciones de negocio optimizadas con Z-ORDER para SQL y BI';

-- 2. Función de enmascaramiento dinámico de PII (OWASP A01/A02)
CREATE OR REPLACE FUNCTION silver.mask_email_hash(email_hash STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('data_engineers') THEN email_hash
  ELSE CONCAT(LEFT(email_hash, 8), '********')
END;

-- 3. Control de acceso basado en roles (RBAC - Principio de Mínimo Privilegio)
-- Ingenieros de datos: gestión completa sobre Bronze, Silver y Gold
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `data_engineers`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA retail_lakehouse_dev.bronze TO `data_engineers`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA retail_lakehouse_dev.silver TO `data_engineers`;
GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA retail_lakehouse_dev.gold TO `data_engineers`;

-- Analistas de datos: solo lectura sobre Silver (con PII enmascarada) y Gold
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.silver TO `data_analysts`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.gold TO `data_analysts`;

-- Service Principal de BI (Power BI / Databricks SQL): lectura exclusiva sobre capa Gold
GRANT USE CATALOG ON CATALOG retail_lakehouse_dev TO `bi_service_principal`;
GRANT USE SCHEMA, SELECT ON SCHEMA retail_lakehouse_dev.gold TO `bi_service_principal`;

-- 4. Etiquetas de clasificación de datos (Data Classification Tags)
ALTER SCHEMA retail_lakehouse_dev.bronze SET TAGS ('layer' = 'bronze', 'sensitivity' = 'restricted');
ALTER SCHEMA retail_lakehouse_dev.silver SET TAGS ('layer' = 'silver', 'sensitivity' = 'confidential');
ALTER SCHEMA retail_lakehouse_dev.gold   SET TAGS ('layer' = 'gold',   'sensitivity' = 'internal');
