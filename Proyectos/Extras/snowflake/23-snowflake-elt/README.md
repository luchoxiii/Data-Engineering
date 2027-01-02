# Proyecto 23 — Modern Cloud ELT on Snowflake (Stages, Idempotent COPY INTO, Streams CDC, Tasks MERGE & Dynamic Tables)

> **Autor:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **Licencia:** MIT License (`LICENSE`)  
> **English documentation:** [README.en.md](README.en.md)

Arquitectura moderna de **Cloud ELT en Snowflake** que incluye el *blueprint* SQL completo de objetos nativos (`sql/01_snowflake_elt_objects.sql`: `FILE FORMAT`, Internal/External `STAGE` con `STORAGE_INTEGRATION`, `COPY INTO` con `ON_ERROR = 'CONTINUE'`, tabla de cuarentena, `STREAM` CDC, `TASK` programado con `MERGE` y `DYNAMIC TABLE` con `TARGET_LAG`) junto a un **simulador local fiel** sobre **SQLite WAL + PyArrow Parquet atómico** con manifest SHA-256 idempotente, aislamiento por fila (`MALFORMED_JSON`, `JSON_NOT_OBJECT`, `PAN_DETECTED_LUHN`), seguimiento de offset CDC, validación `Decimal` exacta, anti-PII/PAN Luhn, auditoría **WORM** y modo nube `snowflake` *fail-closed*.

---

## Tipo de arquitectura

Arquitectura **Modern Cloud ELT Nativa de Snowflake con Fronteras de Confianza (*Trust Boundaries*), Manifest Idempotente, CDC Incremental y Dynamic Tables**:

```mermaid
flowchart LR
    subgraph TB1["Trust Boundary 1: Untrusted Source & Stage Ingestion"]
        STG["Snowflake Stage (CSV / JSONL)<br/>@STG_RETAIL_INTERNAL · S3 STORAGE_INTEGRATION"]
        MAN["Idempotent Manifest Check (stage_loader.py)<br/>copy_load_manifest (file_name + file_sha256)"]
        STG --> MAN
    end

    subgraph TB2["Trust Boundary 2: Validation, Quarantine & CDC Engine"]
        COPY["COPY INTO Engine (ON_ERROR='CONTINUE')<br/>Decimal Exact · SHA-256 Email · Luhn Anti-PAN"]
        QRT["quarantine_orders (Redacted PII/PAN)<br/>JSON_NOT_OBJECT · MALFORMED_JSON · PAN_DETECTED_LUHN"]
        RAW["raw_orders + raw_orders_stream_log<br/>Immutable Staging + CDC Delta Log"]
        TSK["TASK MERGE (cdc_engine.py)<br/>SYSTEM$STREAM_HAS_DATA() -> stream_offsets + MERGE"]
        MAN -- "New or Changed SHA-256" --> COPY
        COPY -- "Invalid / Non-Object JSON / PAN" --> QRT
        COPY -- "Valid Rows (SHA-256 Email)" --> RAW
        RAW --> TSK
    end

    subgraph TB3["Trust Boundary 3: Governed Storage, Atomic Parquet & WORM Audit"]
        LOCK["OS Exclusive Lock (msvcrt / fcntl)<br/>Atomic .tmp Write + PyArrow Readback + os.replace"]
        SLV["silver_orders + silver_orders.parquet<br/>UTC µs UPSERT + payload_sha256"]
        DT["dt_gold_daily_revenue + Parquet<br/>TARGET_LAG='5 minutes' (Date/Region/Currency)"]
        WORM["elt_audit_runs (SQLite WAL WORM)<br/>BEFORE UPDATE / DELETE -> RAISE(ABORT)"]
        TSK --> LOCK
        LOCK --> SLV
        SLV --> DT
        DT --> WORM
    end

    subgraph TB4["Trust Boundary 4: Outputs, RBAC & Cloud Serving"]
        RBAC["RBAC Deny-by-Default (OWASP A01)<br/>bi_analyst · data_engineer · admin"]
        REC["Financial Reconciliation (delta == 0.0)<br/>Silver SQL == Gold SQL == Gold Parquet"]
        EXP["Sanitized CSV Export (CWE-1236)<br/>+ SnowSQL Deploy (deploy_snowflake_elt.ps1)"]
        DT --> RBAC
        RBAC --> REC
        RBAC --> EXP
    end
```

### Mapa de responsabilidades por componente

| Componente / Artefacto | Capa | Responsabilidad técnica exacta |
| :--- | :--- | :--- |
| `src/snowflake_elt/config.py` | Configuración (CWE-20) | Dataclasses inmutables `SnowflakeConnectionSettings` y `SnowflakeEltConfig`; valida `EXECUTION_MODE` (`local`/`snowflake`), `ELT_ENV` (`dev`/`staging`/`prod`), regex estricto `DYNAMIC_TABLE_TARGET_LAG` (`SAFE_TARGET_LAG_RE`) y `validate_snowflake_cloud_requirements()` (rechaza placeholders `replace_`/`change_me`). |
| `src/snowflake_elt/security.py` | Seguridad OWASP A01–A10 | `RBAC_POLICY` + `authorize_action()` (Deny-by-Default para `bi_analyst`, `data_engineer`, `admin`), `hash_pii_email()` (SHA-256 + Rust `portfolio_fast_core` opcional), `_luhn_valid()` + `contains_pan_luhn()`, `redact_pii_text()`, `scan_for_secrets()`, `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236), `safe_subpath()` (CWE-22 + CWE-59 symlinks), `validate_run_id()`, `validate_sql_identifier()` (CWE-89), `sha256_file()` / `verify_file_sha256()` (CWE-208), `sanitize_log_text()` (CWE-117) y `validate_outbound_url()` (CWE-918). |
| `src/snowflake_elt/stage_loader.py` | Stage & COPY INTO | Descubre `.csv`/`.jsonl` en Stage, verifica manifest idempotente `(file_name, file_sha256)` en `copy_load_manifest`, valida montos `Decimal` exactos (sin precisión sub-centavo ni `net_amount < 0`), aísla líneas JSONL no-objeto (`null`, arrays, escalares) con `JSON_NOT_OBJECT`, JSON roto (`MALFORMED_JSON`) y PAN Luhn (`PAN_DETECTED_LUHN`) hacia `quarantine_orders` redactada sin abortar filas válidas, pseudonimiza correos con SHA-256 y registra eventos en `raw_orders` + `raw_orders_stream_log`. |
| `src/snowflake_elt/cdc_engine.py` | Stream CDC, Task & Dynamic Table | Implementa `_elt_lock()` (lock intra-proceso + OS `msvcrt`/`fcntl`), consumo incremental por offset (`stream_offsets`), `MERGE` condicional por `(updated_at_utc, payload_sha256)` hacia `silver_orders`, refresco de `dt_gold_daily_revenue`, `write_parquet_atomic()` con `SILVER_PARQUET_SCHEMA`/`GOLD_PARQUET_SCHEMA` + *readback*, conciliación `Silver == Gold SQL == Gold Parquet`, auditoría **WORM** (`elt_audit_runs`) y `export_gold_csv()`. |
| `src/snowflake_elt/pipeline.py` | Orquestador & CLI | Entrypoint `snowflake-elt`, política *fail-closed* `_ensure_snowflake_cloud_ready()` exigiendo `snowflake-connector-python` y variables `SNOWFLAKE_*` en modo `snowflake`, banderas `--validate-snowflake`, `--stage-dir`, `--export-csv` y salida limpia `--json-summary`. |
| `src/snowflake_elt/validator.py` | Auditoría Estática | Verifica que `sql/01_snowflake_elt_objects.sql` incluya todos los objetos Snowflake requeridos y **cero** credenciales AWS estáticas (`AWS_KEY_ID`/`AWS_SECRET_KEY`), valida `data/stage/*.csv`, `Containerfile` rootless y script PowerShell. |
| `src/snowflake_elt/logger.py` | Observabilidad | Logging estructurado dirigido exclusivamente a `sys.stderr` (`ISO-8601 UTC`) para preservar `stdout` limpio en integraciones CI/CD y `--json-summary`. |
| `sql/01_snowflake_elt_objects.sql` | Blueprint SQL Snowflake | DDL/DML productivo: `CSV_ORDERS_FF`/`JSON_ORDERS_FF`, `STG_RETAIL_INTERNAL` (SSE) y `STG_RETAIL_S3` (`STORAGE_INTEGRATION S3_RETAIL_INT`), `COPY INTO ... ON_ERROR='CONTINUE'`, `VALIDATE(..., JOB_ID => '_last')` -> `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS` (`WHEN SYSTEM$STREAM_HAS_DATA`), `DT_GOLD_DAILY_REVENUE` (`TARGET_LAG = '5 minutes'`) y `VW_FINANCIAL_RECONCILIATION`. |
| `data/stage/orders_20260301.csv`, `orders_20260302.csv` | Datasets Stage | Lotes representativos con 10 filas totales (8 válidas, 1 actualización de estado en `SF-2026-0002` y 2 inválidas: sub-centavo `19.995` y moneda `BTC`) para validar idempotencia `COPY INTO`, cuarentena y CDC. |
| `scripts/deploy_snowflake_elt.ps1` | Automatización Segura | Script PowerShell con `Set-StrictMode`, `[ValidatePattern]` anti-CWE-78, `-DryRun`, `snowsql -o exit_on_error=true` y compuerta `-ApprovalTicket` obligatoria en `prod`. |
| `Containerfile` | Empaquetado OCI | Imagen `docker.io/library/python:3.11-slim` endurecida con usuario no-root `USER appuser` (UID `10001`). |

### Registros de Decisión Arquitectónica (ADRs) y Trade-offs

| ADR | Decisión adoptada | Alternativa rechazada | Justificación y trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · Manifest SHA-256 + `ON_ERROR = 'CONTINUE'` con Cuarentena** | Emular el `LOAD_HISTORY` de Snowflake mediante `(file_name, file_sha256)` en `copy_load_manifest` y aislar filas inválidas, JSON no-objeto (`JSON_NOT_OBJECT`: `null`, arrays, escalares), JSON malformado (`MALFORMED_JSON`) o con PAN (`PAN_DETECTED_LUHN`) en `quarantine_orders` sin abortar el lote completo. | Usar `ON_ERROR = 'ABORT_STATEMENT'` o recargar archivos enteros sin control de checksum ni validación de tipo JSON objeto. | Asegura cargas 100% idempotentes y continuidad operativa frente a líneas corruptas o no-objeto en JSONL; exige monitorear `rows_quarantined` para remediar defectos de origen. |
| **ADR-02 · Consumo CDC Incremental con Offset Atómico (`STREAM` + `TASK MERGE`)** | Registrar deltas en `raw_orders_stream_log`, avanzar `stream_offsets` dentro de la misma transacción SQLite WAL que el `MERGE` condicional a `silver_orders` y condicionar el Task a `SYSTEM$STREAM_HAS_DATA()`. | Reprocesar toda la tabla `raw_orders` en cada corrida programada (`TRUNCATE + INSERT`). | Reduce cómputo de warehouse Snowflake (cero consumo cuando no hay deltas), ignora eventos obsoletos (`updated_at_utc` más antiguo) y preserva historial de cambios; exige acoplamiento transaccional entre `MERGE` y offset. |
| **ADR-03 · `STORAGE_INTEGRATION` sin Claves AWS Estáticas + Fail-Closed Cloud** | Enlazar el Stage externo S3 exclusivamente mediante `STORAGE_INTEGRATION S3_RETAIL_INT` (validado estáticamente prohibiendo `AWS_KEY_ID`/`AWS_SECRET_KEY`) y bloquear `EXECUTION_MODE=snowflake` si falta el conector o variables reales. | Incrustar credenciales IAM en el DDL `CREATE STAGE` o simular localmente en silencio cuando falta `snowflake-connector-python`. | Elimina credenciales de larga duración y evita despliegues falsos en producción; requiere pre-configurar el objeto `STORAGE_INTEGRATION` a nivel cuenta Snowflake. |
| **ADR-04 · Escritura Parquet Atómica + Lock Exclusivo SO + Conciliación Financiera** | Proteger la exportación Silver/Gold Parquet con lock intra-proceso + OS lock (`msvcrt`/`fcntl`), `.tmp` único, *readback* PyArrow con esquema explícito (`SILVER_PARQUET_SCHEMA`/`GOLD_PARQUET_SCHEMA`), `os.replace()` y conciliación `Silver == Gold SQL == Gold Parquet`. | Escribir archivos Parquet sin lock, con esquema inferido (que falla en tablas vacías) o sin paridad financiera. | Impide archivos corruptos bajo concurrencia, soporta stages vacíos con esquema Arrow estricto y garantiza `reconciliation_delta == 0.0` sin mezclar divisas (`GROUP BY order_date, region, currency`). |

---

## Salidas del Pipeline y Posibles Escenarios

### a. Catálogo de artefactos generados

| Artefacto / Tabla | Ubicación real | Formato | Campos / Columnas clave | Propósito |
| :--- | :--- | :--- | :--- | :--- |
| **Base Warehouse SQLite WAL** | `data/warehouse/snowflake_elt.db` | SQLite 3 (`WAL`) | 7 tablas: `copy_load_manifest`, `raw_orders`, `quarantine_orders`, `raw_orders_stream_log`, `stream_offsets`, `silver_orders`, `dt_gold_daily_revenue`, más `elt_audit_runs` (**WORM**) | Simulador transaccional fiel de Snowflake (manifest idempotente, cuarentena redactada, Stream CDC por offset, Silver MERGE, Gold Dynamic Table y auditoría inmutable). |
| **Parquet Silver** | `data/parquet/silver/silver_orders.parquet` | Apache Parquet (`snappy`, `SILVER_PARQUET_SCHEMA`) | `order_id`, `order_date`, `updated_at_utc`, `region`, `currency`, `status`, `quantity`, `unit_price`, `discount_amount`, `net_amount`, `customer_email_hash`, `source_file`, `payload_sha256` | Capa curada deduplicada por `order_id` escrita atómicamente con *readback* PyArrow bajo lock OS. |
| **Parquet Gold (Dynamic Table)** | `data/parquet/gold/dt_gold_daily_revenue.parquet` | Apache Parquet (`snappy`, `GOLD_PARQUET_SCHEMA`) | `order_date`, `region`, `currency`, `orders_count`, `gross_revenue`, `avg_order_value`, `refreshed_at_utc` | Métricas de ingresos diarios sobre órdenes `COMPLETED` separadas por divisa, verificadas contra `silver_orders`. |
| **CSV Gold Sanitizado (opcional `--export-csv`)** | `data/exports/dt_gold_daily_revenue_<run_id>.csv` | CSV UTF-8 (`CWE-1236`) | `order_date`, `region`, `currency`, `orders_count`, `gross_revenue`, `avg_order_value` | Exportación tabular lista para hojas de cálculo/BI con neutralización de fórmulas peligrosas preservando negativos puros. |
| **Lock Exclusivo de SO** | `data/parquet/.snowflake_elt.flock` | Archivo lock OS (`msvcrt`/`fcntl`) | N/A | Coordina exclusividad entre procesos durante `MERGE`, refresco de Dynamic Table y escrituras Parquet atómicas. |
| **Objetos Cloud Snowflake (Blueprint)** | `sql/01_snowflake_elt_objects.sql` | SQL DDL/DML | `CSV_ORDERS_FF`, `JSON_ORDERS_FF`, `STG_RETAIL_INTERNAL`, `STG_RETAIL_S3`, `RAW_ORDERS`, `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS`, `DT_GOLD_DAILY_REVENUE`, `VW_FINANCIAL_RECONCILIATION` | Despliegue nativo en Snowflake vía `SnowSQL` o `scripts/deploy_snowflake_elt.ps1`. |

### b. Estructura real de `--json-summary`

**1. Ejecución ELT (`snowflake-elt --export-csv --json-summary`) — `SnowflakeEltRunSummary`:**

```json
{
  "run_id": "sf-a1b2c3d4e5f6",
  "execution_mode": "local",
  "target_lag": "5 minutes",
  "copy_into": {
    "files_discovered": 2,
    "files_loaded": 2,
    "files_skipped_manifest": 0,
    "rows_parsed": 10,
    "rows_loaded_raw": 8,
    "rows_quarantined": 2,
    "loaded_files": [
      "orders_20260301.csv",
      "orders_20260302.csv"
    ],
    "skipped_files": []
  },
  "cdc_transform": {
    "stream_has_data": true,
    "previous_stream_offset": 0,
    "new_stream_offset": 8,
    "cdc_rows_consumed": 8,
    "silver_rows_total": 7,
    "gold_rows_total": 7,
    "reconciliation_delta": 0.0,
    "silver_parquet_path": "E:\\...\\data\\parquet\\silver\\silver_orders.parquet",
    "gold_parquet_path": "E:\\...\\data\\parquet\\gold\\dt_gold_daily_revenue.parquet"
  },
  "warehouse_db_path": "E:\\...\\data\\warehouse\\snowflake_elt.db",
  "rust_acceleration": {
    "portfolio_fast_core": false
  },
  "csv_export_path": "E:\\...\\data\\exports\\dt_gold_daily_revenue_sf-a1b2c3d4e5f6.csv"
}
```

**2. Auditoría estática (`snowflake-elt --validate-snowflake --json-summary`) — `SnowflakeValidationReport`:**

```json
{
  "passed": true,
  "checks_passed": [
    "sql/01_snowflake_elt_objects.sql completo (FileFormat, Stage, COPY, Quarantine, Stream, Task, DynamicTable)",
    "data/stage/ validado (2 archivos stage listos)",
    "Containerfile validado (FQDN Python 3.11 + USER appuser)",
    "scripts/deploy_snowflake_elt.ps1 validado (Set-StrictMode + ValidatePattern + DryRun)"
  ],
  "issues": []
}
```

| Campo JSON | Tipo | Interpretación operativa |
| :--- | :--- | :--- |
| `run_id` / `execution_mode` / `target_lag` | `str` | Identificador único registrado en `elt_audit_runs` (`sf-<12hex>`), modo activo (`local` o `snowflake`) y objetivo `DYNAMIC_TABLE_TARGET_LAG`. |
| `copy_into.files_discovered` / `files_loaded` / `files_skipped_manifest` | `int` | Archivos `.csv`/`.jsonl` detectados en Stage, archivos nuevos/modificados cargados y archivos omitidos por coincidencia exacta `(file_name, file_sha256)` en `copy_load_manifest`. |
| `copy_into.rows_parsed` / `rows_loaded_raw` / `rows_quarantined` | `int` | Balance estricto por lote (`rows_parsed == rows_loaded_raw + rows_quarantined`); un valor `rows_quarantined > 0` indica aislamiento exitoso sin abortar el resto del archivo. |
| `cdc_transform.stream_has_data` / `previous_stream_offset` / `new_stream_offset` | `bool` / `int` | Emula `SYSTEM$STREAM_HAS_DATA('STR_RAW_ORDERS_CDC')` y el avance atómico del puntero en `stream_offsets`. |
| `cdc_transform.cdc_rows_consumed` / `silver_rows_total` / `gold_rows_total` | `int` | Deltas procesados por `MERGE`, total de órdenes vigentes en `silver_orders` y grupos `(order_date, region, currency)` en `dt_gold_daily_revenue`. |
| `cdc_transform.reconciliation_delta` | `float` | Máxima discrepancia absoluta entre `SUM(net_amount)` en Silver `COMPLETED`, `SUM(gross_revenue)` en Gold SQL y `dt_gold_daily_revenue.parquet` (debe ser `0.0`). |
| `rust_acceleration.portfolio_fast_core` | `bool` | Indica si las primitivas Rust (`hash_pii_email_rs`, `sanitize_csv_batch`) están activas o en fallback puro Python. |
| `csv_export_path` | `str \| null` | Ruta al CSV sanitizado CWE-1236 si se pasó `--export-csv`; `null` en caso contrario. |

### c. Posibles escenarios, estados y códigos de salida

| Escenario operativo | Condición disparadora | Comportamiento exacto del pipeline | Código de salida |
| :--- | :--- | :--- | :--- |
| **Carga inicial limpia (`COPY INTO` + CDC + Dynamic Table)** | Primera corrida contra `data/stage/` (`orders_20260301.csv` y `orders_20260302.csv`). | Carga 2 archivos, ingesta 8 filas válidas en `raw_orders`, aísla 2 filas inválidas (`19.995` sub-centavo y divisa `BTC`) en `quarantine_orders`, aplica `MERGE` (actualiza `SF-2026-0002` de `PENDING` a `COMPLETED`), genera 7 filas Silver / 7 grupos Gold con `reconciliation_delta = 0.0` y escribe en `elt_audit_runs`. | `0` |
| **Re-ejecución idempotente (cero cambios en Stage)** | Segunda corrida sin modificar los archivos de Stage. | `copy_load_manifest` omite todos los archivos (`files_loaded=0`, `files_skipped_manifest=2`); `stream_has_data=false`, `cdc_rows_consumed=0`, el offset no cambia y se registra una nueva auditoría WORM sin reprocesar el `MERGE`. | `0` |
| **Actualización incremental / nuevo archivo o nuevo SHA-256** | Se agrega un archivo `.csv`/`.jsonl` o cambia el contenido (SHA-256) de uno existente. | Solo el archivo nuevo/modificado se vuelve a cargar; el Stream CDC consume únicamente `stream_seq > previous_stream_offset`. El `MERGE` condicional descarta actualizaciones con `(updated_at_utc, payload_sha256)` más antiguos que el estado actual en Silver. | `0` |
| **Stage vacío** | `--stage-dir` apunta a un directorio sin archivos `.csv`/`.jsonl`. | `files_discovered=0`, `stream_has_data=false`, `reconciliation_delta=0.0`; exporta Parquet Silver/Gold vacíos respetando explícitamente `SILVER_PARQUET_SCHEMA` y `GOLD_PARQUET_SCHEMA`. | `0` |
| **Líneas JSONL no-objeto (`JSON_NOT_OBJECT`) y JSON corrupto (`MALFORMED_JSON`)** | Un archivo `.jsonl` mezcla órdenes válidas con `null`, `[1, 2, 3]`, `"scalar"`, `42`, `true` o JSON sintácticamente inválido. | Cada línea no-objeto se aísla en `quarantine_orders` con `error_reason = 'JSON_NOT_OBJECT'` (y sintaxis rota con `'MALFORMED_JSON'`), payload redactado de PII/PAN, **sin abortar** las órdenes válidas del mismo archivo. | `0` |
| **Detección de tarjeta PAN (Luhn) o fallo de dominio (`ON_ERROR_CONTINUE`)** | Fila contiene PAN válido por Luhn, correo sin `@`, `quantity <= 0`, precisión sub-centavo, `net_amount < 0`, o región/divisa/estado fuera de catálogo. | Bloqueo antes de `raw_orders`; fila registrada en `quarantine_orders` con `PAN_DETECTED_LUHN` o `ON_ERROR_CONTINUE: <detalle>` y PII/PAN reemplazados por `[REDACTED_PAN]` / `[REDACTED_EMAIL]` / `[REDACTED_SECRET]`. | `0` |
| **Validación estática (`--validate-snowflake`)** | Verificación de `sql/01_snowflake_elt_objects.sql`, `data/stage/*.csv`, `Containerfile` y `deploy_snowflake_elt.ps1`. | Emite `passed: true` con los 4 checks aprobados (`exit 0`), o `passed: false` con la lista `issues` (p. ej. si faltan tokens SQL o aparecen `AWS_KEY_ID`/`AWS_SECRET_KEY`) y escribe cada problema en `stderr` (`exit 1`). | `0` (OK) / `1` (Fallo) |
| **Modo nube `EXECUTION_MODE=snowflake` sin requisitos (*Fail-Closed*)** | `EXECUTION_MODE=snowflake` sin `snowflake-connector-python` instalado o con variables `SNOWFLAKE_*` faltantes o placeholders (`replace_*`/`change_me*`). | `_ensure_snowflake_cloud_ready()` aborta inmediatamente con `RuntimeError` indicando exactamente las variables/dependencias faltantes (nunca simula en silencio). | `1` (Excepción) |
| **Errores de configuración, RBAC, rutas o integridad WORM/Lock** | `EXECUTION_MODE`/`ELT_ENV`/`DYNAMIC_TABLE_TARGET_LAG` inválidos (`ValueError`), rol no autorizado en `authorize_action()` (`PermissionError`), Path Traversal / Symlink en `safe_subpath()` (`ValueError`), `UPDATE`/`DELETE` sobre `elt_audit_runs` (`sqlite3.IntegrityError`), URL bloqueada por SSRF (`ValueError`) o timeout de lock OS (`TimeoutError`). | Fallo inmediato (*fail-closed*) sin corrupción de tablas ni archivos Parquet (los `.tmp` parciales se eliminan automáticamente en el bloque `except`). | `1` (Excepción) |

### d. Separación de streams (`stdout` vs `stderr`)

- **`stderr`:** recibe todos los eventos estructurados de `src/snowflake_elt/logger.py` (`%(asctime)s | %(levelname)s | %(name)s | %(message)s` en formato `ISO-8601` con sufijo `Z`), los detalles de hallazgos en `--validate-snowflake` y cualquier traza de excepción fatal.
- **`stdout`:** reservado exclusivamente para el resultado de usuario o el documento JSON puro al ejecutar con `--json-summary`, permitiendo tuberías deterministas como `snowflake-elt --json-summary | jq '.cdc_transform.reconciliation_delta'` sin contaminación de logs.

---

## Gobernanza de Datos y Cumplimiento (Compliance)

### Marco de Gobernanza Snowflake, GDPR y PCI-DSS v4.0

- **Snowflake Governance Framework:**
  - **RBAC por capas:** Separación estricta de roles (`bi_analyst`, `data_engineer`, `admin` en `RBAC_POLICY`; `ROLE_ELT_TRANSFORM` en Snowflake) con acceso mínimo privilegiado sobre esquemas `RAW`, `SILVER` y `GOLD`.
  - **Dynamic Data Masking y Tag-Based Classification:** El diseño por esquemas (`RAW` / `SILVER` / `GOLD`) habilita políticas nativas de enmascaramiento dinámico y etiquetas de sensibilidad sobre columnas de cliente y montos financieros.
  - **Time Travel y Fail-Safe:** Las tablas permanentes de Snowflake (`RAW_ORDERS`, `SILVER_ORDERS`, `QUARANTINE_ORDERS`) aprovechan Time Travel (hasta 90 días en Enterprise) y Fail-Safe (7 días) para recuperación ante borrados o DML erróneos sin pérdida de datos.
  - **Idempotencia de `COPY INTO` y DAG de Streams/Tasks:** `LOAD_HISTORY` (64 días nativos / `copy_load_manifest` SHA-256 local), `ON_ERROR = 'CONTINUE'` + `VALIDATE()` a cuarentena y consumo exacto una vez de `STR_RAW_ORDERS_CDC` vía `TSK_MERGE_SILVER_ORDERS`.
- **GDPR (Art. 5, 25 y 32):** Pseudonimización pre-carga de correos con **SHA-256** (`SHA2(LOWER(TRIM($10)), 256)` en SQL Snowflake y `hash_pii_email()` en el simulador); ningún esquema (`RAW`, `SILVER`, `GOLD`) almacena correos en texto plano.
- **PCI-DSS v4.0 (Req. 3 y 10):** Detección algorítmica de tarjetas PAN por **Luhn** (`contains_pan_luhn`) durante `COPY INTO`; las filas con PAN son bloqueadas antes de `RAW_ORDERS` y derivadas a `quarantine_orders` completamente redactadas (`[REDACTED_PAN]`, `[REDACTED_EMAIL]`).

### Clasificación de datos, retención y auditoría WORM

| Nivel de clasificación | Datos / Activos cubiertos | Controles obligatorios | Política de retención y cuarentena |
| :--- | :--- | :--- | :--- |
| **Restricted / PII & PCI** | `customer_email` en archivos Stage, eventuales números PAN o tokens en payloads CSV/JSONL. | Pseudonimización SHA-256 en ingesta, bloqueo Luhn anti-PAN, redacción `[REDACTED_PAN]`/`[REDACTED_EMAIL]`/`[REDACTED_SECRET]` y `scan_for_secrets()`. | Cero persistencia de correos en claro o PAN en `RAW`/`SILVER`/`GOLD`; filas rechazadas quedan en `quarantine_orders` redactadas para remediación controlada. |
| **Confidential** | `RAW_ORDERS`, `SILVER_ORDERS`, `silver_orders.parquet`, `DT_GOLD_DAILY_REVENUE`, credenciales Snowflake / key-pair. | Control de acceso por `RBAC_POLICY` (`bi_analyst`/`data_engineer`/`admin`), cifrado `SNOWFLAKE_SSE` en Internal Stage, `STORAGE_INTEGRATION` sin claves estáticas. | `COPY INTO ... PURGE = FALSE` con retención controlada de Stage; Time Travel Snowflake y versionado de objetos. |
| **Internal** | `copy_load_manifest`, `stream_offsets`, `elt_audit_runs` y logs operativos `stderr`. | Registro inmutable **WORM** en `elt_audit_runs` mediante triggers SQLite `trg_elt_audit_no_update` y `trg_elt_audit_no_delete` (`BEFORE UPDATE` / `BEFORE DELETE -> RAISE(ABORT)`). | Retención *append-only* para linaje de cargas, offsets CDC y conciliación financiera. |
| **Public** | Documentación técnica, blueprint `sql/01_snowflake_elt_objects.sql` y datasets de ejemplo sin PII real. | SAST automático (`B105` cero secretos, validación anti-`AWS_KEY_ID` en SQL). | Repositorio bajo licencia MIT libre de credenciales reales. |

---

## Seguridad OWASP Top 10 (2021) y Matriz CWE

| Categoría OWASP (2021) | CWE(s) | Controles implementados en código, SQL, contenedor e IaC | Verificación automatizada |
| :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-284`, `CWE-22`, `CWE-59` | `RBAC_POLICY` + `authorize_action()` Deny-by-Default (`bi_analyst`, `data_engineer`, `admin`) en `src/snowflake_elt/security.py`; `safe_subpath()` bloquea Path Traversal (`..`) y Symlink Escape (`is_symlink()` acumulativo); `USER appuser` en `Containerfile`. | `test_rbac_deny_by_default_owasp_a01`, `test_safe_subpath_blocks_cwe22`, `test_safe_subpath_blocks_symlink_escape_cwe59`, `test_safe_subpath_symlink_check_deterministic` |
| **A02 · Cryptographic Failures** | `CWE-327`, `CWE-319`, `CWE-798` | SHA-256 PII pre-carga (`hash_pii_email` y `SHA2(..., 256)` en SQL), anti-PAN Luhn (`contains_pan_luhn`, `redact_pii_text`), `HARDCODED_SECRET_RE` + `scan_for_secrets()`, `ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')` y prohibición de `AWS_KEY_ID`/`AWS_SECRET_KEY`. | `test_pan_luhn_row_quarantined_and_redacted`, `test_pii_hash_redaction_and_cwe20_config_validation`, `test_scan_for_secrets_owasp_a02`, SAST `B105` |
| **A03 · Injection** | `CWE-89`, `CWE-1236`, `CWE-78`, `CWE-20` | Consultas SQL parametrizadas (`?`) en `stage_loader.py` y `cdc_engine.py`, `SAFE_SQL_IDENT_RE` + `validate_sql_identifier()`, `sanitize_csv_value()` contra fórmulas CSV preservando negativos puros, regex estricto `SAFE_TARGET_LAG_RE` en `config.py` y `[ValidatePattern]` en `scripts/deploy_snowflake_elt.ps1`. | `test_validate_sql_identifier_owasp_a03`, `test_sanitize_csv_value_cwe1236_and_preserves_negative_numbers`, `test_pii_hash_redaction_and_cwe20_config_validation`, SAST `B608`/`CWE-78`/`CWE-1236` |
| **A04 · Insecure Design** | `CWE-209`, `CWE-755` | Política *fail-closed* en `_ensure_snowflake_cloud_ready()` para `EXECUTION_MODE=snowflake`, aislamiento por fila vía `ON_ERROR='CONTINUE'` hacia `quarantine_orders` (incluyendo `JSON_NOT_OBJECT` para `null`/arrays/escalares), rechazo de precisión sub-centavo y `-ApprovalTicket` obligatorio en `prod`. | `test_fail_closed_snowflake_cloud_mode_requires_connector_and_env`, `test_pan_luhn_row_quarantined_and_redacted`, `test_jsonl_non_object_lines_are_quarantined_without_crash` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | `Containerfile` rootless (`USER appuser`, `--read-only`, `--cap-drop ALL`, `no-new-privileges:true`), imagen base FQDN fijada (`docker.io/library/python:3.11-slim`), `STORAGE_INTEGRATION` obligatorio en Stage S3. | `validate_snowflake_assets()` en `src/snowflake_elt/validator.py`, `check_compliance` |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Dependencias acotadas en `pyproject.toml`/`requirements.txt`, `setuptools>=77.0.0`, extra opcional `.[snowflake]` y ejecución `pytest -q -W error` sin advertencias. | `pytest -q -W error` y `validate_snowflake_assets()` |
| **A07 · Identification & Authentication Failures** | `CWE-287`, `CWE-798` | Soporte de autenticación key-pair (`SNOWFLAKE_PRIVATE_KEY_PATH`) o variables seguras, rechazo automático de placeholders (`replace_*`, `change_me*`) en `config.py`, `validate_run_id()` y cero credenciales en SQL/código. | `test_fail_closed_snowflake_cloud_mode_requires_connector_and_env`, `test_scan_for_secrets_owasp_a02` |
| **A08 · Software & Data Integrity Failures** | `CWE-353`, `CWE-208`, `CWE-362` | `sha256_file()` y `verify_file_sha256()` con `hmac.compare_digest`, manifest idempotente `(file_name, file_sha256)`, Parquet atómico con *readback* y OS lock (`msvcrt`/`fcntl`), triggers WORM en `elt_audit_runs` y conciliación financiera `delta == 0`. | `test_sha256_integrity_verification_owasp_a08`, pruebas de idempotencia CDC y WORM en `tests/test_snowflake_elt.py` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-117`, `CWE-532` | `sanitize_log_text()` neutraliza CRLF (`\r`, `\n`), `\t`, `\x00` y caracteres de control; `redact_pii_text()` limpia secretos/PII/PAN antes de logs y cuarentena; auditoría inmutable en `elt_audit_runs`. | `test_sanitize_log_text_owasp_a09`, `test_pan_luhn_row_quarantined_and_redacted` |
| **A10 · Server-Side Request Forgery (SSRF)** | `CWE-918` | `validate_outbound_url()` impone `https`, bloquea userinfo (`@`), `localhost`/`.local`/`.internal`, IPs privadas/loopback/link-local/metadata (`169.254.169.254`, `10.x`, `127.x`, `::1`, CGNAT), valida `allowed_hosts` y resuelve DNS opcionalmente (`resolve_dns=True`). | `test_validate_outbound_url_ssrf_owasp_a10` |

---

## Ejecución local rápida

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"

# 1. Validar blueprint SQL Snowflake, archivos Stage, Containerfile y script PowerShell
.\.venv\Scripts\snowflake-elt.exe --validate-snowflake --json-summary

# 2. Ejecutar simulador Snowflake ELT (COPY INTO manifest -> Quarantine -> Stream CDC -> Task MERGE -> Dynamic Table)
.\.venv\Scripts\snowflake-elt.exe --export-csv --json-summary

# 3. Ejecutar suite de pruebas (0 warnings)
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Reproducibilidad en Docker y Podman (OCI Rootless)

```bash
# Docker
docker build -t luchoxiii/snowflake-elt:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/snowflake-elt:1.0.0 --json-summary

# Podman (rootless nativo)
podman build -t luchoxiii/snowflake-elt:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/snowflake-elt:1.0.0 --validate-snowflake --json-summary
```

---

## Integración y Aceleración con Rust

Este proyecto integra el acelerador nativo compartido [`portfolio_fast_core`](../../../../rust_core/README.md) (crate Rust `cdylib` + wrapper `ctypes` C-ABI sin dependencias externas) para pseudonimización PII durante `COPY INTO` y sanitización segura de exportaciones CSV:

- **Módulos y primitivas aceleradas en `src/snowflake_elt/`:**
  - `src/snowflake_elt/security.py`: importa `hash_pii_email_rs`, `sanitize_csv_value_rs` y `sanitize_csv_batch` desde `portfolio_fast_core` (expuestos mediante `hash_pii_email`, `sanitize_csv_value` y `sanitize_csv_values_batch`), consumidos por `src/snowflake_elt/stage_loader.py` (cálculo SHA-256 de `customer_email_hash` en ingesta) y `src/snowflake_elt/cdc_engine.py` (sanitización OWASP `CWE-1236` de la exportación Gold CSV `--export-csv`).
- **Compilación e instalación de `rust_core` (opcional):**
  ```powershell
  # Windows (PowerShell 5.1+, desde la raíz de este proyecto)
  Push-Location ..\..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Contenedores (desde la raíz de este proyecto)
  (cd ../../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../../rust_core
  ```
  *(En macOS copiar `libportfolio_fast_core.dylib`.)*
- **Fallback automático a Python puro y verificación en runtime:** Si el binario nativo no está instalado (p. ej. contenedores rootless o CI sin toolchain Rust), el simulador utiliza automáticamente el fallback equivalente en Python puro (`hashlib` + sanitización `CWE-1236`) sin requerir compilación externa. El estado activo se reporta automáticamente en `--json-summary` (`rust_acceleration`) y mediante:
  ```powershell
  python -c "from snowflake_elt.security import rust_acceleration_status; print(rust_acceleration_status())"
  snowflake-elt --export-csv --json-summary
  ```

---

## Despliegue y carga en la nube

> **Guardia *Fail-Closed* (`EXECUTION_MODE=snowflake`) y Arquitectura Multi-Cloud Snowflake (AWS / Azure / GCP):**  
> El proyecto incluye **blueprints nativos de Snowflake** (`sql/01_snowflake_elt_objects.sql`, `scripts/deploy_snowflake_elt.ps1`, `data/stage/orders_20260301.csv`, `data/stage/orders_20260302.csv`, `Containerfile` y [docs/SNOWFLAKE_ELT_ARCHITECTURE.md](docs/SNOWFLAKE_ELT_ARCHITECTURE.md)). Cuando `EXECUTION_MODE=snowflake` está activo, el orquestador (`src/snowflake_elt/pipeline.py` -> `_ensure_snowflake_cloud_ready()`) exige `snowflake-connector-python` (`pip install -e ".[snowflake]"`) y variables reales `SNOWFLAKE_*` sin placeholders (`replace_*`/`change_me*`); en caso contrario **aborta en modo *fail-closed*** (`RuntimeError`) sin simular localmente.  
> Snowflake opera de forma nativa sobre **AWS**, **Microsoft Azure** y **Google Cloud Platform (GCP)** usando **`STORAGE_INTEGRATION` sin credenciales estáticas** (el validador estático `src/snowflake_elt/validator.py` prohíbe explícitamente `AWS_KEY_ID`/`AWS_SECRET_KEY`). Adicionalmente, los artefactos Parquet (`silver_orders.parquet` y `dt_gold_daily_revenue.parquet`) son 100% portables hacia almacenes nativos de cada nube.

### Matriz de equivalencias Multi-Cloud (Snowflake sobre AWS / Azure / GCP)

| Capa / Capacidad | Snowflake sobre AWS *(Blueprint Nativo Incluido)* | Snowflake sobre Microsoft Azure *(Storage Integration Portable)* | Snowflake sobre GCP *(Storage Integration Portable)* |
| :--- | :--- | :--- | :--- |
| **External Stage & Storage Integration** | `STORAGE_PROVIDER = 'S3'` (`S3_RETAIL_INT` -> `STG_RETAIL_S3` sobre `s3://<LANDING_BUCKET>/orders/`, sin `AWS_KEY_ID`) | `STORAGE_PROVIDER = 'AZURE'` (`AZURE_RETAIL_INT` -> `STG_RETAIL_AZURE` sobre ADLS Gen2 / Blob `azure://<STORAGE_ACCOUNT>.blob.core.windows.net/...`) | `STORAGE_PROVIDER = 'GCS'` (`GCS_RETAIL_INT` -> `STG_RETAIL_GCS` sobre `gcs://<GCS_BUCKET>/orders/`) |
| **Carga Idempotente, CDC & Dynamic Tables** | `COPY INTO` (`ON_ERROR='CONTINUE'`) -> `STR_RAW_ORDERS_CDC` -> `TSK_MERGE_SILVER_ORDERS` -> `DT_GOLD_DAILY_REVENUE` (`sql/01_snowflake_elt_objects.sql`) | Mismo DDL/DML `sql/01_snowflake_elt_objects.sql` (solo cambia el `STORAGE_INTEGRATION` y `URL` del External Stage) | Mismo DDL/DML `sql/01_snowflake_elt_objects.sql` (solo cambia el `STORAGE_INTEGRATION` y `URL` del External Stage) |
| **Equivalente Nativo sin Snowflake *(Opcional)*** | S3 + AWS Glue + Amazon Redshift / Athena (consumiendo `silver_orders.parquet` / `dt_gold_daily_revenue.parquet`) | ADLS Gen2 + Synapse / Microsoft Fabric Warehouse (`COPY INTO ... PARQUET`) | GCS + BigQuery (`bq load --source_format=PARQUET`) |
| **Identidad IAM, Key-Pair & Secretos** | IAM Role Trust Policy (`STORAGE_AWS_IAM_USER_ARN` + `EXTERNAL_ID`) + AWS Secrets Manager (`SNOWFLAKE_PRIVATE_KEY_PATH` / password) + KMS | Entra ID Enterprise App Consent (`AZURE_CONSENT_URL`) + Azure Key Vault + Private Link | Service Account Snowflake (`STORAGE_GCP_SERVICE_ACCOUNT` con `roles/storage.objectViewer`) + Secret Manager + Private Service Connect |
| **Observabilidad y Auditoría WORM** | `SNOWFLAKE.ACCOUNT_USAGE` (`LOAD_HISTORY`, `TASK_HISTORY`, `DYNAMIC_TABLE_REFRESH_HISTORY`) + CloudWatch + `elt_audit_runs` | `SNOWFLAKE.ACCOUNT_USAGE` + Azure Monitor / Log Analytics + `elt_audit_runs` | `SNOWFLAKE.ACCOUNT_USAGE` + Cloud Logging / Cloud Audit Logs + `elt_audit_runs` |

Variables de entorno de referencia (`.env.example`): `EXECUTION_MODE`, `ELT_ENV`, `LOG_LEVEL`, `DYNAMIC_TABLE_TARGET_LAG`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD` (o `SNOWFLAKE_PRIVATE_KEY_PATH` para autenticación key-pair RSA), `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`.

### Integración en AWS

1. **Subir los datasets Stage a Amazon S3 cifrado con KMS (sin claves estáticas en SQL):**
   ```powershell
   aws sts get-caller-identity
   aws s3 sync data/stage/ "s3://<LANDING_BUCKET>/orders/" `
     --sse aws:kms --sse-kms-key-id "<KMS_KEY_ARN>"
   ```
2. **Crear `STORAGE_INTEGRATION S3_RETAIL_INT` en Snowflake (IAM Role federado, cero `AWS_KEY_ID`):**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS S3_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'S3'
     ENABLED = TRUE
     STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/<SNOWFLAKE_S3_ROLE>'
     STORAGE_ALLOWED_LOCATIONS = ('s3://<LANDING_BUCKET>/orders/');

   -- Copiar STORAGE_AWS_IAM_USER_ARN y STORAGE_AWS_EXTERNAL_ID a la Trust Policy del IAM Role en AWS
   DESC INTEGRATION S3_RETAIL_INT;
   ```
3. **Desplegar `sql/01_snowflake_elt_objects.sql` de forma controlada con `scripts/deploy_snowflake_elt.ps1`:**
   ```powershell
   # Inyectar credenciales desde AWS Secrets Manager o key-pair RSA antes de desplegar
   .\scripts\deploy_snowflake_elt.ps1 -Environment staging -Action deploy-sql -DryRun
   .\scripts\deploy_snowflake_elt.ps1 -Environment prod -Action deploy-sql -ApprovalTicket CHG-202623
   ```

### Integración en Microsoft Azure

1. **Autenticación Entra ID, creación de contenedor en ADLS Gen2 / Blob y carga de `data/stage/`:**
   ```bash
   az login --tenant "<TENANT_ID>"
   az account set --subscription "<SUBSCRIPTION_ID>"

   az group create --name "<RESOURCE_GROUP>" --location "<AZURE_REGION>"
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RESOURCE_GROUP>" \
     --sku Standard_LRS --kind StorageV2 --hns true --https-only true --allow-blob-public-access false
   az storage container create --name "retail-stage" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az storage blob upload-batch --destination "retail-stage/orders" \
     --source "data/stage" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az keyvault create --name "<KEY_VAULT>" --resource-group "<RESOURCE_GROUP>" --enable-rbac-authorization true
   ```
2. **Crear `STORAGE_INTEGRATION AZURE_RETAIL_INT` y el External Stage equivalente en Snowflake:**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS AZURE_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'AZURE'
     ENABLED = TRUE
     AZURE_TENANT_ID = '<TENANT_ID>'
     STORAGE_ALLOWED_LOCATIONS = ('azure://<STORAGE_ACCOUNT>.blob.core.windows.net/retail-stage/orders/');

   -- Aprobar AZURE_CONSENT_URL y asignar el rol Storage Blob Data Reader al Service Principal de Snowflake
   DESC INTEGRATION AZURE_RETAIL_INT;

   CREATE STAGE IF NOT EXISTS RETAIL_ELT_DB.RAW.STG_RETAIL_AZURE
     URL = 'azure://<STORAGE_ACCOUNT>.blob.core.windows.net/retail-stage/orders/'
     STORAGE_INTEGRATION = AZURE_RETAIL_INT
     FILE_FORMAT = RETAIL_ELT_DB.RAW.CSV_ORDERS_FF
     DIRECTORY = (ENABLE = TRUE);
   ```
3. **Ejecutar el resto de `sql/01_snowflake_elt_objects.sql` (`COPY INTO`, `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS`, `DT_GOLD_DAILY_REVENUE`)** leyendo desde `@RETAIL_ELT_DB.RAW.STG_RETAIL_AZURE` con secretos `SNOWFLAKE_*` inyectados desde **Azure Key Vault**.

### Integración en Google Cloud Platform (GCP)

1. **Autenticación ADC / Workload Identity Federation y carga de `data/stage/` hacia GCS:**
   ```bash
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   gcloud storage buckets create "gs://<GCS_BUCKET>" \
     --location="<GCP_REGION>" --uniform-bucket-level-access --public-access-prevention
   gcloud storage cp data/stage/*.csv "gs://<GCS_BUCKET>/orders/"
   ```
2. **Crear `STORAGE_INTEGRATION GCS_RETAIL_INT` en Snowflake y otorgar permisos al Service Account generado:**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS GCS_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'GCS'
     ENABLED = TRUE
     STORAGE_ALLOWED_LOCATIONS = ('gcs://<GCS_BUCKET>/orders/');

   -- Obtener STORAGE_GCP_SERVICE_ACCOUNT para otorgar acceso de solo lectura en el bucket GCS
   DESC INTEGRATION GCS_RETAIL_INT;

   CREATE STAGE IF NOT EXISTS RETAIL_ELT_DB.RAW.STG_RETAIL_GCS
     URL = 'gcs://<GCS_BUCKET>/orders/'
     STORAGE_INTEGRATION = GCS_RETAIL_INT
     FILE_FORMAT = RETAIL_ELT_DB.RAW.CSV_ORDERS_FF
     DIRECTORY = (ENABLE = TRUE);
   ```
   ```bash
   # Conceder mínimo privilegio (roles/storage.objectViewer) al Service Account de Snowflake
   gcloud storage buckets add-iam-policy-binding "gs://<GCS_BUCKET>" \
     --member="serviceAccount:<STORAGE_GCP_SERVICE_ACCOUNT>" \
     --role="roles/storage.objectViewer"
   ```
3. **Ejecutar `sql/01_snowflake_elt_objects.sql` contra `@RETAIL_ELT_DB.RAW.STG_RETAIL_GCS`** (o, como alternativa portable sin Snowflake, cargar `data/parquet/silver/silver_orders.parquet` y `data/parquet/gold/dt_gold_daily_revenue.parquet` directamente en BigQuery vía `bq load --source_format=PARQUET`), almacenando la llave privada key-pair RSA de Snowflake en **Secret Manager**.
