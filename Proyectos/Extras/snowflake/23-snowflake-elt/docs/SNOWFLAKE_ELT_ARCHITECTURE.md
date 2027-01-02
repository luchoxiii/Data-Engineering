# Arquitectura — Proyecto 23: Modern Cloud ELT on Snowflake

## 1. Flujo ELT Nativo de Snowflake
El blueprint SQL (`sql/01_snowflake_elt_objects.sql`) y el simulador local fiel implementan el ciclo completo de Snowflake moderno:
1. **Stages & File Formats:** Descubrimiento determinístico de archivos en `@STG_RETAIL_INTERNAL` / `@STG_RETAIL_S3` (sin AWS keys estáticas; usa `STORAGE_INTEGRATION`).
2. **Idempotent `COPY INTO` + Manifest SHA-256:** Cada archivo se registra con su hash SHA-256 en `copy_load_manifest`. Re-ejecutar `COPY INTO` omite automáticamente archivos ya cargados, y solo recarga si el contenido cambió (nuevo hash).
3. **Quarantine por fila (`ON_ERROR = 'CONTINUE'`):** Filas con precisión sub-centavo, divisas inválidas, cantidades <= 0 o PAN Luhn se aíslan en `quarantine_orders` con redacción PII/PAN, sin abortar el lote sano.
4. **Streams CDC con Offset Monotónico:** `STR_RAW_ORDERS_CDC` registra cambios en `raw_orders_stream_log` y avanza su cursor `stream_offsets` tras el `MERGE`; si no hay deltas nuevos (`stream_has_data=False`), el Task no reprocesa filas antiguas.
5. **Scheduled Task `MERGE` + Dynamic Table Gold:** El Task aplica `MERGE` condicional en `silver_orders` y refresca `dt_gold_daily_revenue` (`TARGET_LAG = '5 minutes'`), reconciliando totales Silver vs Gold vs Parquet atómico y escribiendo bitácora **WORM**.

## 2. Fail-Closed Cloud Mode (`EXECUTION_MODE=snowflake`)
Cuando `EXECUTION_MODE=snowflake`, el motor exige la presencia de `snowflake-connector-python` y todas las variables obligatorias `SNOWFLAKE_*` (sin valores placeholder `replace_*`), abortando de forma explícita si faltan requisitos en lugar de simular localmente.
