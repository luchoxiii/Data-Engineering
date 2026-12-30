-- ============================================================================
-- Modelo Dimensional (Esquema Estrella) en PostgreSQL — 04-retail-data-warehouse
-- ============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'dw') THEN
        CREATE SCHEMA dw;
    END IF;
END
$$;

-- Dimensión Fecha (clave sustituta YYYYMMDD)
CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_sk       INTEGER      PRIMARY KEY,
    full_date     DATE         NOT NULL UNIQUE,
    year          INTEGER      NOT NULL,
    quarter       INTEGER      NOT NULL,
    month         INTEGER      NOT NULL,
    month_name    VARCHAR(20)  NOT NULL,
    day           INTEGER      NOT NULL,
    day_of_week   INTEGER      NOT NULL,
    is_weekend    BOOLEAN      NOT NULL
);

-- Dimensión Producto
CREATE TABLE IF NOT EXISTS dw.dim_product (
    product_sk    SERIAL         PRIMARY KEY,
    product_id    VARCHAR(50)    NOT NULL UNIQUE,
    product_name  VARCHAR(150)   NOT NULL,
    category      VARCHAR(80)    NOT NULL,
    brand         VARCHAR(80)    NOT NULL,
    unit_cost     NUMERIC(12, 2) CHECK (unit_cost IS NULL OR unit_cost >= 0),
    updated_at    TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- Dimensión Cliente (email almacenado como hash SHA-256 para proteger PII)
CREATE TABLE IF NOT EXISTS dw.dim_customer (
    customer_sk   SERIAL       PRIMARY KEY,
    customer_id   VARCHAR(50)  NOT NULL UNIQUE,
    full_name     VARCHAR(120) NOT NULL,
    email_hash    VARCHAR(64)  NOT NULL,
    segment       VARCHAR(40)  NOT NULL,
    city          VARCHAR(80)  NOT NULL,
    country       VARCHAR(60)  NOT NULL,
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Dimensión Sucursal
CREATE TABLE IF NOT EXISTS dw.dim_store (
    store_sk      SERIAL       PRIMARY KEY,
    store_id      VARCHAR(30)  NOT NULL UNIQUE,
    store_name    VARCHAR(120) NOT NULL,
    region        VARCHAR(60)  NOT NULL,
    city          VARCHAR(80)  NOT NULL,
    store_type    VARCHAR(40)  NOT NULL,
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

-- Tabla de Hechos de Ventas (granularidad: 1 fila por línea de ticket / venta)
CREATE TABLE IF NOT EXISTS dw.fact_sales (
    sales_sk        BIGSERIAL      PRIMARY KEY,
    sale_id         VARCHAR(50)    NOT NULL UNIQUE,
    date_sk         INTEGER        NOT NULL REFERENCES dw.dim_date(date_sk),
    product_sk      INTEGER        NOT NULL REFERENCES dw.dim_product(product_sk),
    customer_sk     INTEGER        NOT NULL REFERENCES dw.dim_customer(customer_sk),
    store_sk        INTEGER        NOT NULL REFERENCES dw.dim_store(store_sk),
    quantity        INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price      NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    discount_pct    NUMERIC(5, 2)  NOT NULL DEFAULT 0.00 CHECK (discount_pct >= 0 AND discount_pct <= 100),
    gross_amount    NUMERIC(14, 2) NOT NULL CHECK (gross_amount >= 0),
    net_amount      NUMERIC(14, 2) NOT NULL CHECK (net_amount >= 0),
    cost_amount     NUMERIC(14, 2) CHECK (cost_amount IS NULL OR cost_amount >= 0),
    margin_amount   NUMERIC(14, 2),
    margin_complete BOOLEAN        NOT NULL DEFAULT TRUE,
    source_updated_at TIMESTAMPTZ  NOT NULL,
    loaded_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_date_sk ON dw.fact_sales(date_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product_sk ON dw.fact_sales(product_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_store_sk ON dw.fact_sales(store_sk);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer_sk ON dw.fact_sales(customer_sk);

-- Control de watermarks para cargas incrementales idempotentes
CREATE TABLE IF NOT EXISTS dw.etl_watermarks (
    entity_name       VARCHAR(80) PRIMARY KEY,
    last_watermark    TIMESTAMPTZ NOT NULL,
    last_run_id       VARCHAR(64) NOT NULL,
    rows_loaded       INTEGER     NOT NULL DEFAULT 0,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
