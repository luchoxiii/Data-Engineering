-- ============================================================================
-- Esquema relacional para el Pipeline ETL de Ventas Minoristas (01-retail-etl)
-- ============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'retail') THEN
        CREATE SCHEMA retail;
    END IF;
END
$$;

-- Tabla principal de ventas limpias y validadas.
-- La clave primaria natural (transaction_id) garantiza idempotencia mediante UPSERT.
CREATE TABLE IF NOT EXISTS retail.sales (
    transaction_id   VARCHAR(50)    PRIMARY KEY,
    sale_date        DATE           NOT NULL,
    store_id         VARCHAR(30)    NOT NULL,
    customer_id      VARCHAR(50)    NOT NULL,
    product_id       VARCHAR(50)    NOT NULL,
    product_name     VARCHAR(150)   NOT NULL,
    category         VARCHAR(80)    NOT NULL,
    quantity         INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price       NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    discount_pct     NUMERIC(5, 2)  NOT NULL DEFAULT 0.00 CHECK (discount_pct >= 0 AND discount_pct <= 100),
    total_amount     NUMERIC(14, 2) NOT NULL CHECK (total_amount >= 0),
    payment_method   VARCHAR(40)    NOT NULL,
    source_file      VARCHAR(255)   NOT NULL,
    ingested_at      TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_sales_sale_date ON retail.sales (sale_date);
CREATE INDEX IF NOT EXISTS idx_sales_store_id ON retail.sales (store_id);
CREATE INDEX IF NOT EXISTS idx_sales_category ON retail.sales (category);

-- Tabla de auditoría y observabilidad de ejecuciones del pipeline.
CREATE TABLE IF NOT EXISTS retail.etl_runs (
    run_id               UUID           PRIMARY KEY,
    started_at           TIMESTAMPTZ    NOT NULL,
    finished_at          TIMESTAMPTZ,
    status               VARCHAR(20)    NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    files_processed      INTEGER        NOT NULL DEFAULT 0,
    rows_read            INTEGER        NOT NULL DEFAULT 0,
    rows_valid           INTEGER        NOT NULL DEFAULT 0,
    rows_quarantined     INTEGER        NOT NULL DEFAULT 0,
    rows_duplicates      INTEGER        NOT NULL DEFAULT 0,
    rows_loaded          INTEGER        NOT NULL DEFAULT 0,
    duration_seconds     NUMERIC(10, 3),
    error_message        TEXT
);
