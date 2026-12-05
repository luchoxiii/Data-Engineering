-- 01_bigquery_datasets_and_iam.sql
-- Inicialización de datasets, controles IAM de privilegios mínimos y tablas base en BigQuery.
-- Reemplazar `<PROJECT_ID>` y `<SERVICE_ACCOUNT_EMAIL>` antes de ejecutar en BigQuery Console.

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.raw_retail`
OPTIONS (
    location = 'US',
    description = 'Zona Raw cargada desde Cloud Storage (solo lectura para dbt).'
);

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.staging_retail`
OPTIONS (
    location = 'US',
    description = 'Vistas staging e intermediate gestionadas por dbt (PII pseudonimizada).'
);

CREATE SCHEMA IF NOT EXISTS `<PROJECT_ID>.marts_retail`
OPTIONS (
    location = 'US',
    description = 'Data Marts dimensionales y agregados particionados/clusterizados para Looker Studio.'
);

-- Privilegios mínimos acotados por dataset (OWASP A01):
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

-- 2. Analistas / Looker Studio: acceso exclusivo de lectura sobre marts_retail (nunca raw_retail).
GRANT `roles/bigquery.dataViewer`
ON SCHEMA `<PROJECT_ID>.marts_retail`
TO 'group:bi-analysts@example.com';
