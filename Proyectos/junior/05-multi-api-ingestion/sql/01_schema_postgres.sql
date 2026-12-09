-- ============================================================================
-- Esquema unificado para ingesta multi-API en PostgreSQL (05-multi-api-ingestion)
-- ============================================================================

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = 'api_hub') THEN
        CREATE SCHEMA api_hub;
    END IF;
END
$$;

-- Contrato de datos común para todas las APIs normalizadas
CREATE TABLE IF NOT EXISTS api_hub.unified_metrics (
    record_id        VARCHAR(120)     PRIMARY KEY,
    source_api       VARCHAR(50)      NOT NULL,
    endpoint         VARCHAR(255)     NOT NULL,
    entity_type      VARCHAR(50)      NOT NULL,
    entity_key       VARCHAR(100)     NOT NULL,
    metric_name      VARCHAR(80)      NOT NULL,
    metric_value     DOUBLE PRECISION NOT NULL,
    unit             VARCHAR(30)      NOT NULL,
    event_timestamp  TIMESTAMPTZ      NOT NULL,
    extracted_at     TIMESTAMPTZ      NOT NULL,
    payload_json     JSONB            NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_unified_metrics_source ON api_hub.unified_metrics (source_api);
CREATE INDEX IF NOT EXISTS idx_unified_metrics_event_ts ON api_hub.unified_metrics (event_timestamp);

-- Auditoría por fuente y ejecución (permite registrar fallos aislados sin bloquear otras APIs)
CREATE TABLE IF NOT EXISTS api_hub.ingestion_runs (
    run_id           VARCHAR(64)  NOT NULL,
    source_api       VARCHAR(50)  NOT NULL,
    endpoint         VARCHAR(255) NOT NULL,
    status           VARCHAR(20)  NOT NULL CHECK (status IN ('SUCCESS', 'FAILED')),
    pages_fetched    INTEGER      NOT NULL DEFAULT 0,
    records_extracted INTEGER     NOT NULL DEFAULT 0,
    records_loaded   INTEGER      NOT NULL DEFAULT 0,
    started_at       TIMESTAMPTZ  NOT NULL,
    finished_at      TIMESTAMPTZ  NOT NULL,
    duration_seconds NUMERIC(10, 3) NOT NULL,
    error_message    TEXT,
    PRIMARY KEY (run_id, source_api)
);
