-- Esquema operacional y analítico PostgreSQL para 10-dataops-orchestration
-- Diseñado para cargas idempotentes, backfills por logical_date y observabilidad DataOps.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS raw.orders_landing (
    order_id           VARCHAR(64)    PRIMARY KEY,
    order_date         DATE           NOT NULL,
    customer_id        VARCHAR(64)    NOT NULL,
    customer_email_sha VARCHAR(64)    NOT NULL,
    store_id           VARCHAR(32)    NOT NULL,
    region             VARCHAR(32)    NOT NULL,
    category           VARCHAR(32)    NOT NULL,
    quantity           INTEGER        NOT NULL CHECK (quantity > 0),
    unit_price         NUMERIC(12, 2) NOT NULL CHECK (unit_price > 0),
    discount_pct       NUMERIC(5, 2)  NOT NULL CHECK (discount_pct >= 0 AND discount_pct <= 100),
    gross_amount       NUMERIC(14, 2) NOT NULL,
    net_amount         NUMERIC(14, 2) NOT NULL,
    status             VARCHAR(20)    NOT NULL CHECK (status IN ('completed', 'cancelled')),
    logical_date       DATE           NOT NULL,
    ingested_utc       TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_orders_logical_date
    ON raw.orders_landing (logical_date, region);

CREATE TABLE IF NOT EXISTS marts.mart_daily_sales (
    order_date          DATE           NOT NULL,
    region              VARCHAR(32)    NOT NULL,
    category            VARCHAR(32)    NOT NULL,
    completed_orders    INTEGER        NOT NULL CHECK (completed_orders >= 0),
    cancelled_orders    INTEGER        NOT NULL CHECK (cancelled_orders >= 0),
    total_units         INTEGER        NOT NULL CHECK (total_units >= 0),
    gross_revenue       NUMERIC(14, 2) NOT NULL,
    net_revenue         NUMERIC(14, 2) NOT NULL CHECK (net_revenue >= 0),
    avg_order_value     NUMERIC(12, 2) NOT NULL,
    updated_utc         TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (order_date, region, category)
);

CREATE TABLE IF NOT EXISTS ops.dag_run_audit (
    run_id              VARCHAR(64)    PRIMARY KEY,
    dag_id              VARCHAR(64)    NOT NULL,
    logical_date        DATE           NOT NULL,
    trigger_type        VARCHAR(32)    NOT NULL,
    status              VARCHAR(24)    NOT NULL,
    rows_read           INTEGER        NOT NULL DEFAULT 0,
    rows_valid          INTEGER        NOT NULL DEFAULT 0,
    rows_quarantined    INTEGER        NOT NULL DEFAULT 0,
    duplicates_removed  INTEGER        NOT NULL DEFAULT 0,
    error_rate_pct      NUMERIC(6, 2)  NOT NULL DEFAULT 0.0,
    duration_ms         NUMERIC(12, 2) NOT NULL DEFAULT 0.0,
    started_utc         TIMESTAMPTZ    NOT NULL,
    finished_utc        TIMESTAMPTZ    NOT NULL
);

CREATE TABLE IF NOT EXISTS ops.task_run_audit (
    id                  BIGSERIAL      PRIMARY KEY,
    run_id              VARCHAR(64)    NOT NULL REFERENCES ops.dag_run_audit(run_id),
    task_id             VARCHAR(64)    NOT NULL,
    status              VARCHAR(24)    NOT NULL,
    attempts            INTEGER        NOT NULL DEFAULT 1,
    duration_ms         NUMERIC(12, 2) NOT NULL DEFAULT 0.0,
    error_message       TEXT           NOT NULL DEFAULT '',
    executed_utc        TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, task_id)
);

CREATE TABLE IF NOT EXISTS ops.sla_alerts (
    alert_id            BIGSERIAL      PRIMARY KEY,
    run_id              VARCHAR(64)    NOT NULL REFERENCES ops.dag_run_audit(run_id),
    logical_date        DATE           NOT NULL,
    severity            VARCHAR(16)    NOT NULL CHECK (severity IN ('WARNING', 'CRITICAL')),
    alert_code          VARCHAR(64)    NOT NULL,
    message             TEXT           NOT NULL,
    created_utc         TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    UNIQUE (run_id, alert_code)
);
