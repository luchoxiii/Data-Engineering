# Project 23 — Modern Cloud ELT on Snowflake (Stages, Idempotent COPY INTO, Streams CDC, Tasks MERGE & Dynamic Tables)

> **Author:** Lucho (`@luchoxiii`) — [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)  
> **License:** MIT License (`LICENSE`)  
> **Documentación en español:** [README.md](README.md)

Modern **Cloud ELT on Snowflake** combining full native Snowflake SQL blueprints (`sql/01_snowflake_elt_objects.sql`: `FILE FORMAT`, Internal/External `STAGE` via `STORAGE_INTEGRATION`, `COPY INTO` with `ON_ERROR = 'CONTINUE'`, Quarantine table, `STREAM` CDC, scheduled `TASK` `MERGE`, and `DYNAMIC TABLE` with `TARGET_LAG`) with a faithful local simulator on **SQLite WAL + atomic PyArrow Parquet** implementing SHA-256 load manifest idempotency, row-level quarantine (`MALFORMED_JSON`, `JSON_NOT_OBJECT`, `PAN_DETECTED_LUHN`), CDC offset tracking, exact `Decimal` validation, anti-PII/Luhn PAN redaction, **WORM** audit triggers, and fail-closed `snowflake` cloud mode.

---

## Architecture Pattern

Native **Snowflake Cloud ELT** structured with explicit **Trust Boundaries**, SHA-256 idempotent load manifests, incremental CDC Streams/Tasks, and Dynamic Tables:

```mermaid
flowchart LR
    subgraph TB1["Trust Boundary 1: Untrusted Source & Stage Ingestion"]
        STG["Snowflake Stage (CSV / JSONL)<br/>@STG_RETAIL_INTERNAL · S3 STORAGE_INTEGRATION"]
        MAN["Idempotent Manifest Check (stage_loader.py)<br/>copy_load_manifest (file_name + file_sha256)"]
        STG --> MAN
    end

    subgraph TB2["Trust Boundary 2: Validation, Quarantine & CDC Engine"]
        COPY["COPY INTO Engine (ON_ERROR='CONTINUE')<br/>Exact Decimal · SHA-256 Email · Luhn Anti-PAN"]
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

### Component Responsibility Table

| Component / Artifact | Layer | Exact Technical Responsibility |
| :--- | :--- | :--- |
| `src/snowflake_elt/config.py` | Configuration (CWE-20) | Immutable `SnowflakeConnectionSettings` and `SnowflakeEltConfig`; validates `EXECUTION_MODE` (`local`/`snowflake`), `ELT_ENV` (`dev`/`staging`/`prod`), strict `DYNAMIC_TABLE_TARGET_LAG` regex (`SAFE_TARGET_LAG_RE`), and `validate_snowflake_cloud_requirements()` (rejecting `replace_`/`change_me` placeholders). |
| `src/snowflake_elt/security.py` | OWASP A01–A10 Controls | `RBAC_POLICY` + `authorize_action()` (Deny-by-Default for `bi_analyst`, `data_engineer`, `admin`), `hash_pii_email()` (SHA-256 + optional Rust `portfolio_fast_core`), `_luhn_valid()` + `contains_pan_luhn()`, `redact_pii_text()`, `scan_for_secrets()`, `sanitize_csv_value()` / `sanitize_csv_values_batch()` (CWE-1236), `safe_subpath()` (CWE-22 + CWE-59 symlink guard), `validate_run_id()`, `validate_sql_identifier()` (CWE-89), `sha256_file()` / `verify_file_sha256()` (CWE-208), `sanitize_log_text()` (CWE-117), and `validate_outbound_url()` (CWE-918). |
| `src/snowflake_elt/stage_loader.py` | Stage & COPY INTO | Discovers `.csv`/`.jsonl` Stage files, enforces idempotent `(file_name, file_sha256)` manifest tracking in `copy_load_manifest`, validates exact `Decimal` monetary values (rejecting sub-cent precision and `net_amount < 0`), isolates non-object JSONL lines (`null`, arrays, scalars) under `JSON_NOT_OBJECT`, broken JSON (`MALFORMED_JSON`), and Luhn PANs (`PAN_DETECTED_LUHN`) into redacted `quarantine_orders` without aborting valid rows, hashes emails via SHA-256, and appends to `raw_orders` + `raw_orders_stream_log`. |
| `src/snowflake_elt/cdc_engine.py` | Stream CDC, Task & Dynamic Table | Implements `_elt_lock()` (in-process + OS lock `msvcrt`/`fcntl`), incremental CDC offset consumption (`stream_offsets`), conditional `MERGE` ordered by `(updated_at_utc, payload_sha256)` into `silver_orders`, `dt_gold_daily_revenue` refresh, `write_parquet_atomic()` with `SILVER_PARQUET_SCHEMA`/`GOLD_PARQUET_SCHEMA` + readback, `Silver == Gold SQL == Gold Parquet` reconciliation, **WORM** audit (`elt_audit_runs`), and `export_gold_csv()`. |
| `src/snowflake_elt/pipeline.py` | Orchestrator & CLI | `snowflake-elt` CLI entrypoint, fail-closed `_ensure_snowflake_cloud_ready()` guard requiring `snowflake-connector-python` and real `SNOWFLAKE_*` env vars in `snowflake` mode, `--validate-snowflake`, `--stage-dir`, `--export-csv`, and clean `--json-summary` output. |
| `src/snowflake_elt/validator.py` | Static Auditing | Verifies `sql/01_snowflake_elt_objects.sql` contains every required Snowflake construct and **zero** static AWS credentials (`AWS_KEY_ID`/`AWS_SECRET_KEY`), checks `data/stage/*.csv`, rootless `Containerfile`, and PowerShell deploy script. |
| `src/snowflake_elt/logger.py` | Observability | Structured logging routed exclusively to `sys.stderr` (`ISO-8601 UTC`), keeping `stdout` strictly JSON-safe for CI/CD and `--json-summary`. |
| `sql/01_snowflake_elt_objects.sql` | Snowflake SQL Blueprint | Production DDL/DML: `CSV_ORDERS_FF`/`JSON_ORDERS_FF`, `STG_RETAIL_INTERNAL` (SSE) & `STG_RETAIL_S3` (`STORAGE_INTEGRATION S3_RETAIL_INT`), `COPY INTO ... ON_ERROR='CONTINUE'`, `VALIDATE(..., JOB_ID => '_last')` -> `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS` (`WHEN SYSTEM$STREAM_HAS_DATA`), `DT_GOLD_DAILY_REVENUE` (`TARGET_LAG = '5 minutes'`), and `VW_FINANCIAL_RECONCILIATION`. |
| `data/stage/orders_20260301.csv`, `orders_20260302.csv` | Stage Datasets | Representative stage batches with 10 total rows (8 valid, 1 status update on `SF-2026-0002`, and 2 invalid rows: sub-cent `19.995` and `BTC` currency) to test `COPY INTO` idempotency, quarantine, and CDC. |
| `scripts/deploy_snowflake_elt.ps1` | Hardened Deployment | PowerShell script with `Set-StrictMode`, `[ValidatePattern]` (anti-CWE-78), `-DryRun`, `snowsql -o exit_on_error=true`, and mandatory `-ApprovalTicket` gate for `prod`. |
| `Containerfile` | OCI Packaging | Hardened `docker.io/library/python:3.11-slim` image running as non-root `USER appuser` (UID `10001`). |

### Architecture Decision Records (ADRs) & Trade-offs

| ADR | Decision | Rejected Alternative | Rationale & Trade-offs |
| :--- | :--- | :--- | :--- |
| **ADR-01 · SHA-256 Load Manifest + `ON_ERROR = 'CONTINUE'` Quarantine** | Mirror Snowflake's `LOAD_HISTORY` with `(file_name, file_sha256)` tracking in `copy_load_manifest` and isolate malformed JSON (`MALFORMED_JSON`), non-object JSONL values (`JSON_NOT_OBJECT`: `null`, arrays, scalars), or PAN-bearing rows (`PAN_DETECTED_LUHN`) into `quarantine_orders` without aborting valid rows. | Use `ON_ERROR = 'ABORT_STATEMENT'` or reload entire files without checksum deduplication or JSON object-type guards. | Guarantees 100% idempotent loads and per-row fault isolation even on mixed JSONL payloads; requires monitoring `rows_quarantined` to remediate upstream data defects. |
| **ADR-02 · Atomic CDC Offset Consumption (`STREAM` + `TASK MERGE`)** | Capture deltas in `raw_orders_stream_log`, advance `stream_offsets` in the same SQLite WAL transaction as the conditional `MERGE` into `silver_orders`, and guard task execution with `SYSTEM$STREAM_HAS_DATA()`. | Re-scan and rebuild `silver_orders` from the full `raw_orders` table on every schedule tick. | Eliminates redundant warehouse compute (zero credits spent when streams have no deltas), ignores stale updates with older `updated_at_utc`, and preserves delta lineage; relies on transactional coupling between `MERGE` and offset commit. |
| **ADR-03 · `STORAGE_INTEGRATION` Without Static AWS Keys + Fail-Closed Cloud** | Connect external S3 stages exclusively through `STORAGE_INTEGRATION S3_RETAIL_INT` (statically rejecting `AWS_KEY_ID`/`AWS_SECRET_KEY`) and fail closed in `EXECUTION_MODE=snowflake` when the connector or real credentials are missing. | Embed static IAM access keys in `CREATE STAGE` or silently fall back to local simulation. | Eliminates long-lived static cloud secrets and prevents accidental local execution in production; requires pre-creating `STORAGE_INTEGRATION` at the Snowflake account level. |
| **ADR-04 · Atomic Parquet Export + OS Exclusive Lock + Financial Reconciliation** | Protect Silver/Gold Parquet exports with in-process + OS exclusive lock (`msvcrt`/`fcntl`), unique `.tmp`, PyArrow readback with explicit schemas (`SILVER_PARQUET_SCHEMA`/`GOLD_PARQUET_SCHEMA`), `os.replace()`, and `Silver == Gold SQL == Gold Parquet` reconciliation. | Write Parquet files without locking, with inferred schemas (which break on empty stages), or without revenue parity checks. | Prevents corrupted Parquet artifacts under concurrency, handles empty stages cleanly, and guarantees `reconciliation_delta == 0.0` without mixing currencies (`GROUP BY order_date, region, currency`). |

---

## Pipeline Outputs & Possible Scenarios

### a. Generated Artifacts Catalog

| Artifact / Table | Exact Location | Format | Key Columns / Fields | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **SQLite WAL Warehouse DB** | `data/warehouse/snowflake_elt.db` | SQLite 3 (`WAL`) | 7 tables: `copy_load_manifest`, `raw_orders`, `quarantine_orders`, `raw_orders_stream_log`, `stream_offsets`, `silver_orders`, `dt_gold_daily_revenue`, plus `elt_audit_runs` (**WORM**) | Faithful transactional Snowflake simulator (idempotent manifest, redacted quarantine, offset-tracked Stream CDC, Silver MERGE, Gold Dynamic Table, and immutable audit trail). |
| **Silver Parquet** | `data/parquet/silver/silver_orders.parquet` | Apache Parquet (`snappy`, `SILVER_PARQUET_SCHEMA`) | `order_id`, `order_date`, `updated_at_utc`, `region`, `currency`, `status`, `quantity`, `unit_price`, `discount_amount`, `net_amount`, `customer_email_hash`, `source_file`, `payload_sha256` | Curated deduplicated order state written atomically with PyArrow readback under OS lock. |
| **Gold Dynamic Table Parquet** | `data/parquet/gold/dt_gold_daily_revenue.parquet` | Apache Parquet (`snappy`, `GOLD_PARQUET_SCHEMA`) | `order_date`, `region`, `currency`, `orders_count`, `gross_revenue`, `avg_order_value`, `refreshed_at_utc` | Daily revenue metrics over `COMPLETED` orders partitioned by currency, reconciled against `silver_orders`. |
| **Sanitized Gold CSV (optional `--export-csv`)** | `data/exports/dt_gold_daily_revenue_<run_id>.csv` | UTF-8 CSV (`CWE-1236`) | `order_date`, `region`, `currency`, `orders_count`, `gross_revenue`, `avg_order_value` | Spreadsheet/BI-safe tabular export neutralizing formula injection prefixes while preserving pure negative numbers. |
| **OS Exclusive Lock File** | `data/parquet/.snowflake_elt.flock` | OS lock (`msvcrt`/`fcntl`) | N/A | Coordinates cross-process exclusivity during `MERGE`, Dynamic Table refresh, and atomic Parquet writes. |
| **Snowflake Cloud Blueprint** | `sql/01_snowflake_elt_objects.sql` | SQL DDL/DML | `CSV_ORDERS_FF`, `JSON_ORDERS_FF`, `STG_RETAIL_INTERNAL`, `STG_RETAIL_S3`, `RAW_ORDERS`, `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS`, `DT_GOLD_DAILY_REVENUE`, `VW_FINANCIAL_RECONCILIATION` | Native Snowflake cloud deployment via `SnowSQL` or `scripts/deploy_snowflake_elt.ps1`. |

### b. Real `--json-summary` Payload Structure

**1. ELT Run (`snowflake-elt --export-csv --json-summary`) — `SnowflakeEltRunSummary`:**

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

**2. Static Validation (`snowflake-elt --validate-snowflake --json-summary`) — `SnowflakeValidationReport`:**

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

| JSON Field | Type | Operational Interpretation |
| :--- | :--- | :--- |
| `run_id` / `execution_mode` / `target_lag` | `str` | Unique audit identifier recorded in `elt_audit_runs` (`sf-<12hex>`), active mode (`local` or `snowflake`), and `DYNAMIC_TABLE_TARGET_LAG` target. |
| `copy_into.files_discovered` / `files_loaded` / `files_skipped_manifest` | `int` | `.csv`/`.jsonl` files found in Stage, new/modified files loaded, and files skipped by exact `(file_name, file_sha256)` match in `copy_load_manifest`. |
| `copy_into.rows_parsed` / `rows_loaded_raw` / `rows_quarantined` | `int` | Exact batch accounting (`rows_parsed == rows_loaded_raw + rows_quarantined`); `rows_quarantined > 0` signals successful per-row isolation without aborting valid rows. |
| `cdc_transform.stream_has_data` / `previous_stream_offset` / `new_stream_offset` | `bool` / `int` | Mirrors `SYSTEM$STREAM_HAS_DATA('STR_RAW_ORDERS_CDC')` and atomic pointer advancement in `stream_offsets`. |
| `cdc_transform.cdc_rows_consumed` / `silver_rows_total` / `gold_rows_total` | `int` | Deltas merged into Silver, total active orders in `silver_orders`, and `(order_date, region, currency)` aggregates in `dt_gold_daily_revenue`. |
| `cdc_transform.reconciliation_delta` | `float` | Maximum absolute discrepancy across Silver `COMPLETED` `SUM(net_amount)`, Gold SQL `SUM(gross_revenue)`, and `dt_gold_daily_revenue.parquet` (expected `0.0`). |
| `rust_acceleration.portfolio_fast_core` | `bool` | Shows whether optional Rust primitives (`hash_pii_email_rs`, `sanitize_csv_batch`) are active or running on pure-Python fallback. |
| `csv_export_path` | `str \| null` | Path to the CWE-1236 sanitized CSV export when `--export-csv` is passed; `null` otherwise. |

### c. Possible Scenarios, States & Exit Codes

| Operational Scenario | Triggering Condition | Exact Pipeline Behavior | Exit Code |
| :--- | :--- | :--- | :--- |
| **Clean initial load (`COPY INTO` + CDC + Dynamic Table)** | First run against `data/stage/` (`orders_20260301.csv` & `orders_20260302.csv`). | Loads 2 files, ingests 8 valid rows into `raw_orders`, quarantines 2 invalid rows (sub-cent `19.995` and `BTC` currency) into `quarantine_orders`, runs `MERGE` (updating `SF-2026-0002` from `PENDING` to `COMPLETED`), produces 7 Silver rows / 7 Gold groups with `reconciliation_delta = 0.0`, and appends to `elt_audit_runs`. | `0` |
| **Idempotent rerun (zero stage changes)** | Second run with unchanged stage files. | `copy_load_manifest` skips both files (`files_loaded=0`, `files_skipped_manifest=2`); `stream_has_data=false`, `cdc_rows_consumed=0`, offset stays unchanged, and a new WORM audit record is appended without re-running `MERGE`. | `0` |
| **Incremental delta / modified file SHA-256** | New `.csv`/`.jsonl` file added or existing file content changes (new SHA-256). | Only the new/changed file is ingested; Stream CDC consumes strictly `stream_seq > previous_stream_offset`. Conditional `MERGE` ignores stale events with older `(updated_at_utc, payload_sha256)`. | `0` |
| **Empty stage directory** | `--stage-dir` points to a folder with no `.csv`/`.jsonl` files. | `files_discovered=0`, `stream_has_data=false`, `reconciliation_delta=0.0`; writes valid 0-row Silver/Gold Parquet files using explicit `SILVER_PARQUET_SCHEMA` and `GOLD_PARQUET_SCHEMA`. | `0` |
| **Non-object JSONL lines (`JSON_NOT_OBJECT`) & malformed JSON (`MALFORMED_JSON`)** | A `.jsonl` stage file mixes valid order objects with `null`, `[1, 2, 3]`, `"scalar"`, `42`, `true`, or syntactically broken JSON. | Each non-object value is quarantined into `quarantine_orders` with `error_reason = 'JSON_NOT_OBJECT'` (and broken syntax with `'MALFORMED_JSON'`), PII/PAN redacted, **without aborting** valid rows in the same file. | `0` |
| **Luhn PAN detection or domain violation (`ON_ERROR_CONTINUE`)** | Row contains a Luhn-valid PAN, invalid email, `quantity <= 0`, sub-cent price, negative `net_amount`, or unknown region/currency/status. | Blocked before `raw_orders`; routed to `quarantine_orders` with `PAN_DETECTED_LUHN` or `ON_ERROR_CONTINUE: <reason>` and PII/PAN scrubbed (`[REDACTED_PAN]`, `[REDACTED_EMAIL]`, `[REDACTED_SECRET]`). | `0` |
| **Static asset validation (`--validate-snowflake`)** | Checks `sql/01_snowflake_elt_objects.sql`, `data/stage/*.csv`, `Containerfile`, and `deploy_snowflake_elt.ps1`. | Emits `passed: true` with 4 checks passed (`exit 0`), or `passed: false` listing `issues` (e.g., missing SQL tokens or prohibited `AWS_KEY_ID`/`AWS_SECRET_KEY`) and prints each issue to `stderr` (`exit 1`). | `0` (Pass) / `1` (Fail) |
| **Cloud mode `EXECUTION_MODE=snowflake` missing prerequisites (Fail-Closed)** | `EXECUTION_MODE=snowflake` without `snowflake-connector-python` installed or with missing/placeholder (`replace_*`/`change_me*`) `SNOWFLAKE_*` variables. | `_ensure_snowflake_cloud_ready()` immediately raises `RuntimeError` listing exact missing dependencies/variables (never silently falls back to local simulation). | `1` (Exception) |
| **Config, RBAC, Path, WORM, SSRF, or Lock errors** | Invalid `EXECUTION_MODE`/`ELT_ENV`/`DYNAMIC_TABLE_TARGET_LAG` (`ValueError`), RBAC denial in `authorize_action()` (`PermissionError`), CWE-22/CWE-59 traversal/symlink in `safe_subpath()` (`ValueError`), `UPDATE`/`DELETE` on `elt_audit_runs` (`sqlite3.IntegrityError`), blocked SSRF URL (`ValueError`), or OS lock timeout (`TimeoutError`). | Fails closed immediately with zero partial/corrupt Parquet artifacts (unique `.tmp` files are cleaned up in the `except` block). | `1` (Exception) |

### d. Stream Separation (`stdout` vs `stderr`)

- **`stderr`:** receives all structured operational logs from `src/snowflake_elt/logger.py` (`%(asctime)s | %(levelname)s | %(name)s | %(message)s` in `ISO-8601` format with `Z` suffix), validation failure details from `--validate-snowflake`, and fatal exception tracebacks.
- **`stdout`:** reserved exclusively for the concise human summary or pure JSON payload when `--json-summary` is passed, enabling clean CI/CD piping such as `snowflake-elt --json-summary | jq '.cdc_transform.reconciliation_delta'`.

---

## Data Governance & Regulatory Compliance

### Snowflake Governance Framework, GDPR & PCI-DSS v4.0

- **Snowflake Governance Framework:**
  - **Layered RBAC:** Strict role separation (`bi_analyst`, `data_engineer`, `admin` in `RBAC_POLICY`; `ROLE_ELT_TRANSFORM` in Snowflake) enforcing least-privilege grants across `RAW`, `SILVER`, and `GOLD` schemas.
  - **Dynamic Data Masking & Tag-Based Classification:** Explicit `RAW` / `SILVER` / `GOLD` schema isolation supports native Snowflake masking policies and object-tagging classification on customer and monetary columns.
  - **Time Travel & Fail-Safe:** Permanent Snowflake tables (`RAW_ORDERS`, `SILVER_ORDERS`, `QUARANTINE_ORDERS`) leverage Time Travel (up to 90 days on Enterprise) and 7-day Fail-Safe for point-in-time recovery from accidental DML or drops.
  - **Idempotent `COPY INTO` & Streams/Tasks DAG:** Native 64-day `LOAD_HISTORY` (mirrored locally via SHA-256 `copy_load_manifest`), `ON_ERROR = 'CONTINUE'` + `VALIDATE()` quarantine capture, and exactly-once delta consumption from `STR_RAW_ORDERS_CDC` via `TSK_MERGE_SILVER_ORDERS`.
- **GDPR (Art. 5, 25, 32):** Pre-load **SHA-256** email pseudonymization (`SHA2(LOWER(TRIM($10)), 256)` in Snowflake SQL and `hash_pii_email()` locally); cleartext emails never land in `RAW`, `SILVER`, or `GOLD`.
- **PCI-DSS v4.0 (Req. 3 & 10):** Algorithmic **Luhn** PAN detection (`contains_pan_luhn`) during `COPY INTO`; PAN-bearing rows are blocked before `RAW_ORDERS` and quarantined with full redaction (`[REDACTED_PAN]`, `[REDACTED_EMAIL]`).

### Data Classification, Retention & WORM Guarantees

| Classification | Covered Data / Assets | Mandatory Controls | Retention & Quarantine Policy |
| :--- | :--- | :--- | :--- |
| **Restricted / PII & PCI** | Raw `customer_email` in Stage files, accidental PANs or secrets in CSV/JSONL payloads. | Pre-load SHA-256 hashing, Luhn PAN blocking, `[REDACTED_PAN]`/`[REDACTED_EMAIL]`/`[REDACTED_SECRET]` scrubbing, and `scan_for_secrets()`. | Zero cleartext email or PAN persistence in `RAW`/`SILVER`/`GOLD`; rejected rows are routed to redacted `quarantine_orders` for governed remediation. |
| **Confidential** | `RAW_ORDERS`, `SILVER_ORDERS`, `silver_orders.parquet`, `DT_GOLD_DAILY_REVENUE`, Snowflake credentials / key-pair. | Enforced via `RBAC_POLICY` (`bi_analyst`/`data_engineer`/`admin`), `SNOWFLAKE_SSE` Internal Stage encryption, and `STORAGE_INTEGRATION` without static keys. | `COPY INTO ... PURGE = FALSE` with governed stage lifecycle; Snowflake Time Travel and Fail-Safe protection. |
| **Internal** | `copy_load_manifest`, `stream_offsets`, `elt_audit_runs`, and runtime `stderr` logs. | Immutable **WORM** ledger on `elt_audit_runs` enforced by SQLite triggers `trg_elt_audit_no_update` and `trg_elt_audit_no_delete` (`BEFORE UPDATE` / `BEFORE DELETE -> RAISE(ABORT)`). | Append-only retention for load lineage, CDC offset history, and financial reconciliation evidence. |
| **Public** | Technical docs, `sql/01_snowflake_elt_objects.sql` blueprint, and synthetic stage CSV samples without real PII. | Automated SAST (`B105` zero hardcoded secrets, static SQL check banning `AWS_KEY_ID`/`AWS_SECRET_KEY`). | MIT-licensed repository free of production credentials or real customer data. |

---

## OWASP Top 10 (2021) & CWE Security Matrix

| OWASP Category (2021) | CWE(s) | Implemented Code, SQL, Container & IaC Controls | Automated Verification |
| :--- | :--- | :--- | :--- |
| **A01 · Broken Access Control** | `CWE-284`, `CWE-22`, `CWE-59` | `RBAC_POLICY` + `authorize_action()` Deny-by-Default (`bi_analyst`, `data_engineer`, `admin`) in `src/snowflake_elt/security.py`; `safe_subpath()` blocks path traversal (`..`) and symlink escape (cumulative `is_symlink()`); rootless `USER appuser` in `Containerfile`. | `test_rbac_deny_by_default_owasp_a01`, `test_safe_subpath_blocks_cwe22`, `test_safe_subpath_blocks_symlink_escape_cwe59`, `test_safe_subpath_symlink_check_deterministic` |
| **A02 · Cryptographic Failures** | `CWE-327`, `CWE-319`, `CWE-798` | Pre-load SHA-256 PII (`hash_pii_email` and Snowflake `SHA2(..., 256)`), Luhn anti-PAN (`contains_pan_luhn`, `redact_pii_text`), `HARDCODED_SECRET_RE` + `scan_for_secrets()`, `ENCRYPTION = (TYPE = 'SNOWFLAKE_SSE')`, and ban on static `AWS_KEY_ID`/`AWS_SECRET_KEY`. | `test_pan_luhn_row_quarantined_and_redacted`, `test_pii_hash_redaction_and_cwe20_config_validation`, `test_scan_for_secrets_owasp_a02`, SAST `B105` |
| **A03 · Injection** | `CWE-89`, `CWE-1236`, `CWE-78`, `CWE-20` | Parameterized SQL (`?`) in `stage_loader.py` and `cdc_engine.py`, `SAFE_SQL_IDENT_RE` + `validate_sql_identifier()`, `sanitize_csv_value()` neutralizing CSV formula injection while preserving pure negative numbers, strict `SAFE_TARGET_LAG_RE` in `config.py`, and `[ValidatePattern]` in `scripts/deploy_snowflake_elt.ps1`. | `test_validate_sql_identifier_owasp_a03`, `test_sanitize_csv_value_cwe1236_and_preserves_negative_numbers`, `test_pii_hash_redaction_and_cwe20_config_validation`, SAST `B608`/`CWE-78`/`CWE-1236` |
| **A04 · Insecure Design** | `CWE-209`, `CWE-755` | Fail-closed `_ensure_snowflake_cloud_ready()` guard for `EXECUTION_MODE=snowflake`, per-row `ON_ERROR='CONTINUE'` quarantine isolation (including `JSON_NOT_OBJECT` for `null`/arrays/scalars), sub-cent `Decimal` rejection, and mandatory `-ApprovalTicket` gate in `prod`. | `test_fail_closed_snowflake_cloud_mode_requires_connector_and_env`, `test_pan_luhn_row_quarantined_and_redacted`, `test_jsonl_non_object_lines_are_quarantined_without_crash` |
| **A05 · Security Misconfiguration** | `CWE-16`, `CWE-250` | Rootless `Containerfile` (`USER appuser`, `--read-only`, `--cap-drop ALL`, `no-new-privileges:true`), pinned FQDN base image (`docker.io/library/python:3.11-slim`), mandatory `STORAGE_INTEGRATION` for S3 stage. | `validate_snowflake_assets()` in `src/snowflake_elt/validator.py`, `check_compliance` |
| **A06 · Vulnerable & Outdated Components** | `CWE-1104` | Pinned dependency floors in `pyproject.toml`/`requirements.txt`, `setuptools>=77.0.0`, optional `.[snowflake]` extra, and `pytest -q -W error` zero-warning enforcement. | `pytest -q -W error` & `validate_snowflake_assets()` |
| **A07 · Identification & Authentication Failures** | `CWE-287`, `CWE-798` | Supports key-pair authentication (`SNOWFLAKE_PRIVATE_KEY_PATH`) or secret-injected password, automatic rejection of placeholder values (`replace_*`, `change_me*`) in `config.py`, `validate_run_id()`, and zero hardcoded credentials. | `test_fail_closed_snowflake_cloud_mode_requires_connector_and_env`, `test_scan_for_secrets_owasp_a02` |
| **A08 · Software & Data Integrity Failures** | `CWE-353`, `CWE-208`, `CWE-362` | `sha256_file()` & `verify_file_sha256()` using constant-time `hmac.compare_digest`, idempotent `(file_name, file_sha256)` manifest, atomic Parquet writes with readback & OS lock (`msvcrt`/`fcntl`), WORM triggers on `elt_audit_runs`, and `delta == 0` financial reconciliation. | `test_sha256_integrity_verification_owasp_a08`, CDC idempotency & WORM tests in `tests/test_snowflake_elt.py` |
| **A09 · Security Logging & Monitoring Failures** | `CWE-117`, `CWE-532` | `sanitize_log_text()` neutralizes CRLF (`\r`, `\n`), `\t`, `\x00`, and control chars; `redact_pii_text()` scrubs secrets/PII/PAN before logs and quarantine; immutable `elt_audit_runs` ledger. | `test_sanitize_log_text_owasp_a09`, `test_pan_luhn_row_quarantined_and_redacted` |
| **A10 · Server-Side Request Forgery (SSRF)** | `CWE-918` | `validate_outbound_url()` enforces `https` only, rejects embedded userinfo (`@`), `localhost`/`.local`/`.internal`, private/loopback/link-local/metadata IPs (`169.254.169.254`, `10.x`, `127.x`, `::1`, CGNAT), validates `allowed_hosts`, and optionally verifies resolved DNS (`resolve_dns=True`). | `test_validate_outbound_url_ssrf_owasp_a10` |

---

## Quick Local Run

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev]"
.\.venv\Scripts\snowflake-elt.exe --validate-snowflake --json-summary
.\.venv\Scripts\snowflake-elt.exe --export-csv --json-summary
.\.venv\Scripts\pytest.exe -q -W error
```

---

## Docker & Podman Reproducibility

```bash
docker build -t luchoxiii/snowflake-elt:1.0.0 -f Containerfile .
docker run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data" luchoxiii/snowflake-elt:1.0.0 --json-summary

podman build -t luchoxiii/snowflake-elt:1.0.0 -f Containerfile .
podman run --rm --read-only --cap-drop ALL --security-opt no-new-privileges:true \
  -v "$(pwd)/data:/app/data:Z" luchoxiii/snowflake-elt:1.0.0 --validate-snowflake --json-summary
```

---

## Rust Integration & Native Acceleration

This project integrates the shared native Rust accelerator [`portfolio_fast_core`](../../../../rust_core/README.md) (a zero-dependency Rust `cdylib` loaded in-process via `ctypes` C-ABI) for pre-load PII pseudonymization during `COPY INTO` and CSV export sanitization:

- **Accelerated modules & primitives in `src/snowflake_elt/`:**
  - `src/snowflake_elt/security.py`: imports `hash_pii_email_rs`, `sanitize_csv_value_rs`, and `sanitize_csv_batch` from `portfolio_fast_core` (wrapped as `hash_pii_email`, `sanitize_csv_value`, and `sanitize_csv_values_batch`), consumed by `src/snowflake_elt/stage_loader.py` (SHA-256 `customer_email_hash` during ingestion) and `src/snowflake_elt/cdc_engine.py` (OWASP `CWE-1236` sanitization for `--export-csv`).
- **Building & installing `rust_core` (optional):**
  ```powershell
  # Windows (PowerShell 5.1+, from this project root)
  Push-Location ..\..\..\..\rust_core
  cargo test
  cargo build --release
  Copy-Item target\release\portfolio_fast_core.dll python\portfolio_fast_core\portfolio_fast_core.dll -Force
  Pop-Location
  pip install --no-deps --no-build-isolation ..\..\..\..\rust_core
  ```
  ```bash
  # Linux / macOS / Containers (from this project root)
  (cd ../../../../rust_core && cargo test && cargo build --release && cp target/release/libportfolio_fast_core.so python/portfolio_fast_core/)
  pip install --no-deps --no-build-isolation ../../../../rust_core
  ```
  *(On macOS copy `libportfolio_fast_core.dylib`.)*
- **Automatic pure-Python fallback & runtime verification:** When the compiled native binary is absent (e.g., rootless OCI containers or CI without Cargo/Rust), the simulator transparently falls back to pure Python (`hashlib` + `CWE-1236` sanitization) with zero external build requirements. Active status is surfaced automatically in `--json-summary` (`rust_acceleration`) and via:
  ```powershell
  python -c "from snowflake_elt.security import rust_acceleration_status; print(rust_acceleration_status())"
  snowflake-elt --export-csv --json-summary
  ```

---

## Cloud Deployment & Data Loading

> **Fail-Closed Cloud Guard (`EXECUTION_MODE=snowflake`) & Multi-Cloud Snowflake Architecture (AWS / Azure / GCP):**  
> This project ships with **native Snowflake SQL blueprints** (`sql/01_snowflake_elt_objects.sql`, `scripts/deploy_snowflake_elt.ps1`, `data/stage/orders_20260301.csv`, `data/stage/orders_20260302.csv`, `Containerfile`, and [docs/SNOWFLAKE_ELT_ARCHITECTURE.md](docs/SNOWFLAKE_ELT_ARCHITECTURE.md)). When `EXECUTION_MODE=snowflake` is set, the orchestrator (`src/snowflake_elt/pipeline.py` -> `_ensure_snowflake_cloud_ready()`) requires `snowflake-connector-python` (`pip install -e ".[snowflake]"`) and real non-placeholder `SNOWFLAKE_*` variables (`replace_*`/`change_me*` are rejected); otherwise it **fails closed** (`RuntimeError`) instead of silently falling back to local simulation.  
> Snowflake runs natively on **AWS**, **Microsoft Azure**, and **Google Cloud Platform (GCP)** via **secretless `STORAGE_INTEGRATION`** (the static auditor `src/snowflake_elt/validator.py` explicitly forbids `AWS_KEY_ID`/`AWS_SECRET_KEY`). In addition, the Parquet outputs (`silver_orders.parquet` and `dt_gold_daily_revenue.parquet`) remain 100% portable to native cloud warehouses.

### Multi-Cloud Service Mapping (Snowflake on AWS / Azure / GCP)

| Layer / Capability | Snowflake on AWS *(Native Built-In Blueprint)* | Snowflake on Microsoft Azure *(Portable Storage Integration)* | Snowflake on GCP *(Portable Storage Integration)* |
| :--- | :--- | :--- | :--- |
| **External Stage & Storage Integration** | `STORAGE_PROVIDER = 'S3'` (`S3_RETAIL_INT` -> `STG_RETAIL_S3` on `s3://<LANDING_BUCKET>/orders/`, zero `AWS_KEY_ID`) | `STORAGE_PROVIDER = 'AZURE'` (`AZURE_RETAIL_INT` -> `STG_RETAIL_AZURE` on ADLS Gen2 / Blob `azure://<STORAGE_ACCOUNT>.blob.core.windows.net/...`) | `STORAGE_PROVIDER = 'GCS'` (`GCS_RETAIL_INT` -> `STG_RETAIL_GCS` on `gcs://<GCS_BUCKET>/orders/`) |
| **Idempotent Load, CDC & Dynamic Tables** | `COPY INTO` (`ON_ERROR='CONTINUE'`) -> `STR_RAW_ORDERS_CDC` -> `TSK_MERGE_SILVER_ORDERS` -> `DT_GOLD_DAILY_REVENUE` (`sql/01_snowflake_elt_objects.sql`) | Same `sql/01_snowflake_elt_objects.sql` DDL/DML (only External Stage `STORAGE_INTEGRATION` and `URL` change) | Same `sql/01_snowflake_elt_objects.sql` DDL/DML (only External Stage `STORAGE_INTEGRATION` and `URL` change) |
| **Cloud-Native Alternative *(Optional)*** | S3 + AWS Glue + Amazon Redshift / Athena (loading `silver_orders.parquet` / `dt_gold_daily_revenue.parquet`) | ADLS Gen2 + Synapse / Microsoft Fabric Warehouse (`COPY INTO ... PARQUET`) | GCS + BigQuery (`bq load --source_format=PARQUET`) |
| **IAM, Key-Pair Auth & Secrets** | IAM Role Trust Policy (`STORAGE_AWS_IAM_USER_ARN` + `EXTERNAL_ID`) + AWS Secrets Manager (`SNOWFLAKE_PRIVATE_KEY_PATH` / password) + KMS | Entra ID Enterprise App Consent (`AZURE_CONSENT_URL`) + Azure Key Vault + Private Link | Snowflake Service Account (`STORAGE_GCP_SERVICE_ACCOUNT` with `roles/storage.objectViewer`) + Secret Manager + Private Service Connect |
| **Observability & WORM Audit** | `SNOWFLAKE.ACCOUNT_USAGE` (`LOAD_HISTORY`, `TASK_HISTORY`, `DYNAMIC_TABLE_REFRESH_HISTORY`) + CloudWatch + `elt_audit_runs` | `SNOWFLAKE.ACCOUNT_USAGE` + Azure Monitor / Log Analytics + `elt_audit_runs` | `SNOWFLAKE.ACCOUNT_USAGE` + Cloud Logging / Cloud Audit Logs + `elt_audit_runs` |

Reference environment variables (`.env.example`): `EXECUTION_MODE`, `ELT_ENV`, `LOG_LEVEL`, `DYNAMIC_TABLE_TARGET_LAG`, `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD` (or `SNOWFLAKE_PRIVATE_KEY_PATH` for RSA key-pair auth), `SNOWFLAKE_ROLE`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`.

### AWS Integration

1. **Upload Stage datasets to KMS-encrypted Amazon S3 (zero static keys in SQL):**
   ```powershell
   aws sts get-caller-identity
   aws s3 sync data/stage/ "s3://<LANDING_BUCKET>/orders/" `
     --sse aws:kms --sse-kms-key-id "<KMS_KEY_ARN>"
   ```
2. **Create `STORAGE_INTEGRATION S3_RETAIL_INT` in Snowflake (federated IAM Role, zero `AWS_KEY_ID`):**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS S3_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'S3'
     ENABLED = TRUE
     STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<ACCOUNT_ID>:role/<SNOWFLAKE_S3_ROLE>'
     STORAGE_ALLOWED_LOCATIONS = ('s3://<LANDING_BUCKET>/orders/');

   -- Copy STORAGE_AWS_IAM_USER_ARN and STORAGE_AWS_EXTERNAL_ID into your AWS IAM Role Trust Policy
   DESC INTEGRATION S3_RETAIL_INT;
   ```
3. **Deploy `sql/01_snowflake_elt_objects.sql` safely using `scripts/deploy_snowflake_elt.ps1`:**
   ```powershell
   # Inject credentials from AWS Secrets Manager or RSA key-pair before deploying
   .\scripts\deploy_snowflake_elt.ps1 -Environment staging -Action deploy-sql -DryRun
   .\scripts\deploy_snowflake_elt.ps1 -Environment prod -Action deploy-sql -ApprovalTicket CHG-202623
   ```

### Microsoft Azure Integration

1. **Authenticate via Entra ID, create an ADLS Gen2 / Blob container, and upload `data/stage/`:**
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
2. **Create `STORAGE_INTEGRATION AZURE_RETAIL_INT` and the equivalent External Stage in Snowflake:**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS AZURE_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'AZURE'
     ENABLED = TRUE
     AZURE_TENANT_ID = '<TENANT_ID>'
     STORAGE_ALLOWED_LOCATIONS = ('azure://<STORAGE_ACCOUNT>.blob.core.windows.net/retail-stage/orders/');

   -- Approve AZURE_CONSENT_URL and grant Storage Blob Data Reader to Snowflake's Service Principal
   DESC INTEGRATION AZURE_RETAIL_INT;

   CREATE STAGE IF NOT EXISTS RETAIL_ELT_DB.RAW.STG_RETAIL_AZURE
     URL = 'azure://<STORAGE_ACCOUNT>.blob.core.windows.net/retail-stage/orders/'
     STORAGE_INTEGRATION = AZURE_RETAIL_INT
     FILE_FORMAT = RETAIL_ELT_DB.RAW.CSV_ORDERS_FF
     DIRECTORY = (ENABLE = TRUE);
   ```
3. **Apply the remainder of `sql/01_snowflake_elt_objects.sql` (`COPY INTO`, `QUARANTINE_ORDERS`, `STR_RAW_ORDERS_CDC`, `TSK_MERGE_SILVER_ORDERS`, `DT_GOLD_DAILY_REVENUE`)** reading from `@RETAIL_ELT_DB.RAW.STG_RETAIL_AZURE` with `SNOWFLAKE_*` secrets fetched from **Azure Key Vault**.

### Google Cloud Platform (GCP) Integration

1. **Authenticate via ADC / Workload Identity Federation and upload `data/stage/` to GCS:**
   ```bash
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"

   gcloud storage buckets create "gs://<GCS_BUCKET>" \
     --location="<GCP_REGION>" --uniform-bucket-level-access --public-access-prevention
   gcloud storage cp data/stage/*.csv "gs://<GCS_BUCKET>/orders/"
   ```
2. **Create `STORAGE_INTEGRATION GCS_RETAIL_INT` in Snowflake and grant read access to Snowflake's GCS Service Account:**
   ```sql
   CREATE STORAGE INTEGRATION IF NOT EXISTS GCS_RETAIL_INT
     TYPE = EXTERNAL_STAGE
     STORAGE_PROVIDER = 'GCS'
     ENABLED = TRUE
     STORAGE_ALLOWED_LOCATIONS = ('gcs://<GCS_BUCKET>/orders/');

   -- Retrieve STORAGE_GCP_SERVICE_ACCOUNT to bind least-privilege GCS permissions
   DESC INTEGRATION GCS_RETAIL_INT;

   CREATE STAGE IF NOT EXISTS RETAIL_ELT_DB.RAW.STG_RETAIL_GCS
     URL = 'gcs://<GCS_BUCKET>/orders/'
     STORAGE_INTEGRATION = GCS_RETAIL_INT
     FILE_FORMAT = RETAIL_ELT_DB.RAW.CSV_ORDERS_FF
     DIRECTORY = (ENABLE = TRUE);
   ```
   ```bash
   # Grant least-privilege read access (roles/storage.objectViewer) to Snowflake's Service Account
   gcloud storage buckets add-iam-policy-binding "gs://<GCS_BUCKET>" \
     --member="serviceAccount:<STORAGE_GCP_SERVICE_ACCOUNT>" \
     --role="roles/storage.objectViewer"
   ```
3. **Execute `sql/01_snowflake_elt_objects.sql` against `@RETAIL_ELT_DB.RAW.STG_RETAIL_GCS`** (or, as a Snowflake-free portable option, load `data/parquet/silver/silver_orders.parquet` and `data/parquet/gold/dt_gold_daily_revenue.parquet` directly into BigQuery via `bq load --source_format=PARQUET`), storing Snowflake's RSA key-pair in **Secret Manager**.
