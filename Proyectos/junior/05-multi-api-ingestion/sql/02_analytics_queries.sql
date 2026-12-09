-- ============================================================================
-- Consultas analíticas y de monitoreo multi-API (05-multi-api-ingestion)
-- ============================================================================

-- 1. Resumen de registros unificados por fuente y tipo de entidad
SELECT
    source_api,
    entity_type,
    COUNT(*)                     AS total_records,
    MIN(event_timestamp)         AS first_event,
    MAX(event_timestamp)         AS latest_event
FROM api_hub.unified_metrics
GROUP BY source_api, entity_type
ORDER BY source_api, entity_type;

-- 2. Estado de carga por API en las últimas ejecuciones (detección de fallos aislados)
SELECT
    run_id,
    source_api,
    status,
    pages_fetched,
    records_extracted,
    records_loaded,
    duration_seconds,
    error_message
FROM api_hub.ingestion_runs
ORDER BY started_at DESC, source_api
LIMIT 15;
