# Multi-Level & Domain Extra Projects — Data Engineering Portfolio (`16`–`29`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **14 complementary and domain-specialized projects (`16`–`29`)** organized by **technical tier and industry vertical** inside `projects/extras/`: **Advanced Cloud & Capstone (`16`–`20`)**, **Snowflake ELT (`23`)**, **Microsoft Fabric Lakehouse (`29`)**, **Data Science / Graphs / GraphRAG / NLP (`21`, `22`, `25`)**, and **Industry Verticals (`24`, `26`, `27`, `28` — Finance, Geospatial, Oil & Gas, and Mining)**.

All **14 projects (`16`–`29`) are implemented, hardened, and verified (`497 passed` under `pytest -W error`, 0 failures, 0 skipped, 0 warnings, 0 SAST/compliance findings)** following the same engineering standards as `01`–`15`: decoupled architecture documented with ADRs and trust boundaries, verified idempotency, domain regulatory compliance, **OWASP Top 10 (2021) A01–A10 / CWE** security controls, and **Docker + Podman reproducibility** (`Containerfile` rootless).

---

## Architectural Map of Sub-Levels, Boundaries & Verticals (`extras/`)

```mermaid
flowchart TB
    subgraph L1["Advanced Cloud & Capstone Tier (16–20)"]
        P16["16 · E-Commerce Data Lake<br/>S3 → Glue/PySpark → Hive Parquet → Athena"]
        P17["17 · IoT Streaming<br/>Sensors → Kinesis → Lambda → S3 + SNS"]
        P18["18 · Financial Warehouse<br/>S3 COPY → Redshift Star Schema → Spectrum"]
        P19["19 · ML Feature Store<br/>EMR Spark → Point-in-Time RFM + PSI → SageMaker"]
        P20["20 · Enterprise Capstone<br/>Batch + Stream → Medallion + DW + RBAC + IaC"]
    end

    subgraph L2["Cloud DW, Fabric & AI / Graph / NLP Specializations (21, 22, 23, 25, 29)"]
        P23["23 · Snowflake ELT<br/>Stage → COPY INTO → Streams/Tasks → Dynamic Tables"]
        P29["29 · Microsoft Fabric Lakehouse<br/>OneLake Files/raw → Medallion V-Order → SQL Endpoint & Direct Lake"]
        P21["21 · Neo4j Retail Graph<br/>Idempotent ETL → Neo4j 5 + GDS Recommender"]
        P22["22 · GraphRAG Neo4j<br/>Vector Index + Validated KG → Multi-Hop QA + Citations"]
        P25["25 · NLP Ticket Triage<br/>PII Masking → SafeJSON Model + HITL Gate"]
    end

    subgraph L3["Industry Verticals (24, 26, 27, 28)"]
        P24["24 · Finance (Market Risk)<br/>Zero Look-Ahead VaR/CVaR · Kupiec · Basel III"]
        P26["26 · Geospatial (GIS)<br/>Metric UTM CRS · Spatial Join · GeoParquet"]
        P27["27 · Energy (Oil & Gas)<br/>Arps Curves (soft_l1/AICc) · SPE-PRMS EUR"]
        P28["28 · Mining (Geostatistics)<br/>QA/QC · Variogram · LOOCV Kriging vs IDW · JORC"]
    end

    STD["Cross-Cutting Portfolio Standards<br/>Atomic Parquet/GeoParquet (OS Lock + Readback) · SQLite WAL WORM<br/>OWASP Top 10 (A01–A10) · Domain Compliance · Rootless Docker & Podman"]

    L1 --> STD
    L2 --> STD
    L3 --> STD
```

---

## Complete Catalog of Extra Projects (`16`–`29`)

| # | Subfolder / Project | Level / Domain | Status | What It Builds | Architecture Used | Core Stack |
| :-: | :--- | :---: | :---: | :--- | :--- | :--- |
| **16** | [advanced/16-ecommerce-data-lake](advanced/16-ecommerce-data-lake/README.en.md) | Advanced (Cloud) | ✅ Implemented (`34 passed`) | E-commerce Data Lake writing partitioned Parquet (`snapshot`/`incremental`), Glue/Athena DDL, PII-safe quarantine, RBAC, WORM audit, and OWASP A01–A10 (`34 passed`). | **Serverless Data Lake (S3 Raw → Glue/PySpark → S3 Curated Parquet → Athena)**. | AWS S3, AWS Glue, PySpark, PyArrow/Parquet, Athena |
| **17** | [advanced/17-iot-streaming](advanced/17-iot-streaming/README.en.md) | Advanced (Streaming) | ✅ Implemented (`27 passed`) | Deterministic 100-sensor IoT simulator with `(sensor, metric)` windows, Z-score variability floor, DLQ, Parquet, RBAC, and OWASP A01–A10 (`27 passed`). | **Serverless Event-Driven Streaming (Sensors → Kinesis → Lambda → S3 + SNS)**. | Amazon Kinesis, AWS Lambda, S3, SNS, PyArrow, Python |
| **18** | [advanced/18-financial-warehouse](advanced/18-financial-warehouse/README.en.md) | Advanced (DW) | ✅ Implemented (`27 passed`) | Kimball financial DW with atomic journal replacement, per-entry SOX reconciliation, Redshift `COPY`/Spectrum, and OWASP A01–A10 (`27 passed`). | **Cloud Analytical DW (S3 → Redshift COPY → Star Schema → Spectrum/BI)**. | Amazon Redshift, S3, Spectrum, SQL, Decimal, Python |
| **19** | [advanced/19-ml-feature-engineering](advanced/19-ml-feature-engineering/README.en.md) | Advanced (MLOps) | ✅ Implemented (`28 passed`) | Distributed RFM/temporal feature pipeline with `event_id` dedup, full-timestamp offline cuts, point-in-time joins, PSI drift, RBAC, and OWASP A01–A10 (`28 passed`). | **Distributed Feature Pipeline (S3 → EMR/Spark → SageMaker Feature Store → ML)**. | AWS EMR, Apache Spark, PySpark, SageMaker Feature Store, Parquet |
| **20** | [advanced/20-enterprise-capstone](advanced/20-enterprise-capstone/README.en.md) | Advanced (Capstone) | ✅ Implemented (`35 passed`) | End-to-end platform with per-partition watermarks, strict integer quantities, Medallion Parquet, Deny-by-Default RBAC, WORM, SOC 2/ISO 27001/PCI-DSS, and OWASP A01–A10 (`35 passed`). | **Unified Enterprise Platform (Batch/Stream → Lakehouse → DW → BI + IaC/CI/CD)**. | AWS/Azure/GCP, Spark, Kafka, Airflow, dbt, Terraform |
| **21** | [data-science/21-neo4j-retail-graph](data-science/21-neo4j-retail-graph/README.en.md) | Specialization (Graphs) | ✅ Implemented (`24 passed`) | Purchase graph modeling, strict ISO-4217 currency allowlist, hybrid Jaccard/Cross-Sell/PageRank recommendations, and Louvain communities (`24 passed`). | **Graph Analytics Pipeline (Idempotent ETL → Neo4j 5 → GDS Jaccard/Louvain/PageRank)**. | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](data-science/22-graphrag-neo4j/README.en.md) | Specialization (AI/Graphs) | ✅ Implemented (`26 passed`) | Multi-hop QA combining Neo4j 5 Vector Index and validated KG with symmetric evaluation (`chunk`/`entity`/`multihop` under identical `top_k`) (`26 passed`). | **Hybrid GraphRAG (Validated Extraction → Neo4j 5 Vector Index + KG → Multi-Hop Retrieval)**. | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | [snowflake/23-snowflake-elt](snowflake/23-snowflake-elt/README.en.md) | Semi-Senior (Cloud DW) | ✅ Implemented (`25 passed`) | Incremental Snowflake ELT (`STAGE`/`COPY INTO`, CDC Streams, Tasks DAG, non-object JSON quarantine, Dynamic Tables), Snowflake governance, RBAC, and OWASP A01–A10 (`25 passed`). | **Modern Cloud ELT (Stage → COPY INTO → Streams/Tasks → Quarantine + Dynamic Tables)**. | Snowflake, SQL, Python (`snowflake-connector-python`), Parquet |
| **24** | [finanzas/24-market-risk-backtesting](finanzas/24-market-risk-backtesting/README.en.md) | Vertical (Finance) | ✅ Implemented (`54 passed`) | OHLCV price DQ, log returns, zero look-ahead VaR/CVaR, initial-wealth drawdown, Kupiec POF, Basel III / FRTB / BCBS 239 compliance, and OWASP A01–A10 (`54 passed`). | **Quant Risk & Backtesting Pipeline (Validation → Parquet Series → VaR/CVaR/Kupiec Engine)**. | Python, Pandas, NumPy, SciPy, PyArrow/Parquet, SQLite WAL |
| **25** | [data-science/25-nlp-ticket-classification](data-science/25-nlp-ticket-classification/README.en.md) | Specialization (NLP) | ✅ Implemented (`32 passed`) | Spanish support ticket classifier with pre-ML PII masking, leakage-free global `group_stratified` split, SHA-256 verification (`CWE-502`), and WAL audit (`32 passed`). | **Governed NLP Pipeline (PII Masking → TF-IDF + Calibrated LogReg → Triage + WORM Audit)**. | Python, `scikit-learn`, `joblib`, JSON Schema, SQLite WAL, Rust |
| **26** | [geoespacial/26-geospatial-pipeline](geoespacial/26-geospatial-pipeline/README.en.md) | Vertical (GIS) | ✅ Implemented (`54 passed`) | Geometry validation (`make_valid`), strict metric CRS (`meter`, `factor=1.0`), boundary-inclusive spatial join with deterministic tie-breaking, GeoParquet, and OWASP A01–A10 (`54 passed`). | **Spatial ETL Pipeline (CRS Validation → Reprojection → Spatial Join → GeoParquet)**. | GeoPandas, Shapely, `pyproj`, GeoParquet, SQLite WAL |
| **27** | [energia/27-oil-gas-decline-curves](energia/27-oil-gas-decline-curves/README.en.md) | Vertical (Oil & Gas) | ✅ Implemented (`32 passed`) | Per-well Arps decline curves (`soft_l1` + AICc), calendar-month day validation & shut-in rate coherence, SPE-PRMS EUR (`P90`/`P50`/`P10`), and Parquet (`32 passed`). | **Reservoir Analytics & DCA Pipeline (ETL → Robust Arps `soft_l1` + AICc → SPE-PRMS EUR + WORM Audit)**. | Python, SciPy, NumPy, Pandas, PyArrow/Parquet, SQLite WAL, Rust |
| **28** | [mineria/28-mining-grade-model](mineria/28-mining-grade-model/README.en.md) | Vertical (Mining) | ✅ Implemented (`57 passed`) | Strict QA/QC (collar depth bounds, mandatory controls, per-sample CRM bias, surveys), leakage-free per-fold LOOCV variogram refit, Kriging vs IDW, JORC/NI 43-101, and OWASP A01–A10 (`57 passed`). | **Geostatistical Modeling Pipeline (QA/QC → Variogram → Kriging/IDW → Grade-Tonnage)**. | Python, SciPy (`cKDTree`, `curve_fit`), NumPy, Pandas, Parquet |
| **29** | [fabric/29-microsoft-fabric-lakehouse](fabric/29-microsoft-fabric-lakehouse/README.en.md) | Specialization (Fabric) | ✅ Implemented (`29 passed`) | Simple Medallion Lakehouse on Microsoft Fabric (OneLake `Files/raw/` → Bronze/Silver/Gold Delta V-Order → SQL Analytics Endpoint & Direct Lake) with atomic local engine + `manifest.json` and OWASP A01–A10 (`29 passed`). | **OneLake Medallion Lakehouse (Files/Raw → Bronze/Silver/Gold V-Order → SQL Endpoint & Direct Lake)**. | Microsoft Fabric, OneLake, PySpark, T-SQL, Direct Lake, PyArrow, SQLite WAL, Rust |
| | **Extras Total (`16`–`29`)** | **14/14 active** | **✅ 497 passed** | **0 failures · 0 skipped · 0 warnings (`pytest -W error`) · 0 SAST/compliance findings · 14/14 `.ps1` valid AST** | **Rootless OCI Docker & Podman (`USER appuser`)** | **AWS · Azure/Fabric · Snowflake · Neo4j · GIS · Quant · Oil & Gas · Mining** |

---

## Folder Structure inside `projects/extras/`

```text
projects/extras/
├── README.md
├── README.en.md
├── LICENSE
├── advanced/          # 16–20 (✅): E-Commerce, IoT, Financial DW, ML Features, Capstone
├── snowflake/         # 23 (✅): Incremental Snowflake ELT
├── fabric/            # 29 (✅): Microsoft Fabric OneLake Medallion & Direct Lake
├── data-science/      # 21 (✅), 22 (✅), 25 (✅): Neo4j Graph, GraphRAG, NLP Tickets
├── finanzas/          # 24 (✅): Market Risk & Backtesting
├── geoespacial/       # 26 (✅): GIS & GeoParquet
├── energia/           # 27 (✅): Oil & Gas Decline Curves (Arps + SPE-PRMS EUR)
└── mineria/           # 28 (✅): Geostatistics & Mining Grade Model
```

- **Data Science Specialization Guide (`21`, `22`, `25`):** [English](data-science/README.en.md) | [Español](data-science/README.md) | [MIT License](data-science/LICENSE)
- **Energy Vertical Guide (`27`):** [English](energia/README.en.md) | [Español](energia/README.md) | [MIT License](energia/LICENSE)

---

## Outputs & Possible Scenarios Quick Guide (`16`–`28`)

Every project README includes a dedicated `## Pipeline Outputs & Possible Scenarios` section detailing exact generated files/tables, a real `--json-summary` payload, and all operational/error exit codes:

| # | Primary Generated Outputs | Key States & Possible Scenarios | CLI Exit Codes |
| :-: | :--- | :--- | :---: |
| **16** | Hive Parquet (`year=YYYY/month=MM/orders.parquet`), DLQ Parquet, SQLite WAL + WORM catalog, `--json-summary` | `snapshot` (prunes stale partitions; empty = `0` rows) vs `incremental` (`order_id` merge), PII/CWE-1236 quarantine, `cloud` fail-closed block. | `0` OK · `1` error/fail-closed · `2` CLI |
| **17** | Partitioned telemetry/alerts Parquet, DLQ, SQLite WAL WORM, `--json-summary` | `ROLLING_ZSCORE` alerts (incl. flatline jump via `METRIC_STD_FLOORS`), `(sensor_id, metric)` isolated windows, late events, SSRF block. | `0` OK · `1` error/fail-closed · `2` CLI |
| **18** | Kimball SQLite WAL (`dim_*`, `fct_ledger_entries`), atomic Parquet, `JournalReconciliationReport`, `--json-summary` | Exact `0.00` global & per-`journal_id` reconciliation, atomic journal replacement with zero orphan lines, unbalanced entry quarantine. | `0` OK · `1` error/imbalance · `2` CLI |
| **19** | Full-timestamp offline Parquet (`customer_rfm_YYYYMMDDTHHMMSS_ffffffZ.parquet`), Online SQLite WAL WORM, optional CSV, `--json-summary` | Intraday cuts (`02:00`/`03:00`) preserved without overwrite, `duplicate_events_dropped`, zero future leakage, PSI `STABLE` / `MODERATE` / `SIGNIFICANT`. | `0` OK · `1` error/fail-closed · `2` CLI |
| **20** | Bronze/Silver/Gold Parquet, Kimball DW SQLite WAL WORM, FinOps/SLO report, `--json-summary` | SLO `HEALTHY` / `BREACHED` / `NO_DATA`, per-partition watermarks (consolidated `min`), non-int/`bool` quantities to DLQ, Luhn PAN & RBAC blocks. | `0` OK · `1` error/RBAC · `2` CLI |
| **21** | Sanitized CSVs (`recommendations.csv`, `communities.csv`, `quarantine.csv`), `graph_metrics.json`, SQLite WORM, Neo4j 5 graph | `memory` vs `neo4j` (GDS or pure-Cypher fallback), `"USDX"` ISO-4217 quarantine, 3-stage hybrid cascade (incl. cold-start), `num_customers=0` rejected. | `0` OK · `1` error |
| **22** | `evaluation_report.csv` (13 cols), `kg_triples.csv`, `graphrag_summary.json`, `graphrag_quarantine.csv`, SQLite WORM, Neo4j 5 Vector + KG | `ANSWERED` with faithful citations vs `INSUFFICIENT_EVIDENCE`, symmetric Vector vs Hybrid eval (`chunk`/`entity`/`multihop` at identical `top_k`), OWASP LLM01 block. | `0` OK · `1` error |
| **23** | Atomic Silver/Gold Parquet, SQLite WAL (Stage, Raw, CDC Stream, Silver, Dynamic Table, Quarantine, WORM), `--json-summary` | `COPY INTO` quarantining `JSON_NOT_OBJECT` / `MALFORMED_JSON` / Luhn PAN while loading valid rows, idempotent CDC rerun (`0` changes), `cloud` fail-closed. | `0` OK · `1` error/fail-closed · `2` CLI |
| **24** | `market_risk_backtest.parquet`, `backtest_summary.csv`, `price_quarantine.csv`, `market_risk_summary.json`, SQLite WAL WORM | Basel III `GREEN` / `YELLOW` / `RED`, Kupiec POF `ACCEPT_MODEL` / `REJECT_MODEL`, initial-wealth `1.0` drawdown, `>35%` corporate-action spikes flagged. | `0` OK · `1` error/params |
| **25** | `ticket_classifier.json` + `model_manifest.json` (`SHA-256`, zero pickle), `triage_predictions.csv`, `nlp_summary.json`, SQLite WAL WORM | `auto_routed` vs `manual_review` (HITL gate), leakage-free global `group_stratified` split, `CWE-502` rejection on tampered artifact or `.pkl`/`.joblib`. | `0` OK · `1` error |
| **26** | `coverage_incidents.geoparquet`, `district_coverage_summary.csv`, `spatial_quarantine.csv`, `geospatial_summary.json`, SQLite WAL WORM | `make_valid` geometry repair vs quarantine, boundary-inclusive `intersects` spatial join with `(incident_id, district_id)` tie-break, non-metric CRS (`EPSG:2263`) rejected. | `0` OK · `1` error/invalid CRS |
| **27** | `well_forecasts.parquet`, `dca_well_summary.csv`, `dca_alerts.csv`, `dca_quarantine.csv`, `dca_summary.json`, SQLite WAL WORM / PostgreSQL 16 | AICc Exponential vs Modified Hyperbolic selection, `P90 < P50 < P10` EUR, valid shut-in (`days=0, rates=0`) vs `ZERO_DAYS_POSITIVE_RATE` & calendar-month quarantine. | `0` OK · `1` error |
| **28** | `block_model_3d.parquet`, `grade_tonnage_curve.csv`, `qaqc_quarantine.csv`, `mining_summary.json`, SQLite WAL WORM | QA/QC `PASS` / `FAIL` (mean or individual CRM bias `>10%`) / `INSUFFICIENT_EVIDENCE` (0 controls), `ASSAY_EXCEEDS_COLLAR_DEPTH`, leakage-free LOOCV Kriging vs IDW. | `0` OK · `1` error |
| **29** | `Tables/silver_sales_vN.parquet`, `Tables/gold_daily_sales_vN.parquet`, `Tables/manifest.json`, `sales_quarantine.csv`, `fabric_sql_endpoint.db` (WORM), `--json-summary` | Idempotent OneLake Medallion (`reconciliation_delta == 0.0`), atomic rollback on Gold failure keeping `manifest.json` consistent, fail-closed `EXECUTION_MODE=fabric` & RBAC. | `0` OK · `1` error/RBAC · `2` CLI |

---

## Governance, Regulatory Compliance & OWASP Top 10 (2021) Security

All 9 advanced and vertical projects (`16`–`20`, `23`, `24`, `26`, `28`) provide **architecture documentation with trust-boundary diagrams + 4 ADRs**, a **domain-specific regulatory compliance matrix**, and test-verified controls in `src/*/security.py` + `tests/test_security.py` covering **OWASP Top 10 (2021) A01–A10**:

| OWASP Category / Framework | Verified Controls in Code & Tests (`16`–`20`, `23`, `24`, `26`, `28`) |
| :--- | :--- |
| **A01 · Broken Access Control (`CWE-22`, `CWE-59`, `CWE-285`)** | Domain Deny-by-Default RBAC (`RBAC_POLICY` + `authorize_action`), strict `safe_subpath` containment (`is_relative_to`), and cumulative symlink escape rejection (`is_symlink`). |
| **A02 · Cryptographic Failures (`CWE-319`, `CWE-798`)** | `SHA-256` PII pseudonymization, Luhn anti-PAN blocking & quarantine/DLQ redaction (`redact_pii_text`), `scan_for_secrets`, and KMS/TLS 1.2+ in Terraform/Cloud blueprints. |
| **A03 · Injection (`CWE-78`, `CWE-89`, `CWE-1236`)** | Parameterized SQL + `validate_sql_identifier`, CSV formula injection neutralization (`sanitize_csv_value` with Rust/Python parity), PowerShell `[ValidatePattern]` on all `.ps1` scripts. |
| **A04–A07 · Design, Config, Components & Auth** | Strict domain contracts (exact `Decimal`, zero data leakage / zero look-ahead, fail-closed `cloud` mode), rootless OCI `Containerfile` (`USER appuser`, `--read-only`, `--cap-drop ALL`), least-privilege IAM/OIDC. |
| **A08 · Software & Data Integrity (`CWE-208`)** | Atomic Parquet/GeoParquet writes (unique `.tmp` + readback + OS kernel lock `msvcrt`/`fcntl`), constant-time `verify_file_sha256` (`hmac.compare_digest`). |
| **A09 · Security Logging & Monitoring (`CWE-117`)** | Structured UTC `stderr` logging, CRLF log-forging neutralization (`sanitize_log_text`), and immutable **SQLite WAL WORM** audit triggers (`BEFORE UPDATE` / `BEFORE DELETE -> ABORT`). |
| **A10 · SSRF (`CWE-918`)** | `validate_outbound_url` enforces HTTPS-only, rejects embedded userinfo, `localhost`/`.internal`/`.local`, private/loopback/metadata IPs (`169.254.169.254`), and DNS rebinding. |
| **Regulatory Frameworks** | **GDPR** (`16`, `19`, `20`, `23`, `24`, `26`, `28`), **PCI-DSS v4.0** (`16`, `18`, `19`, `20`, `23`, `24`), **IEC 62443 / NIST 800-82 / SOC 2** (`17`, `20`), **SOX 404** (`18`), **EU AI Act / NIST AI RMF** (`19`), **ISO 27001** (`20`), **Snowflake Governance** (`23`), **Basel III / FRTB / BCBS 239 / SR 11-7** (`24`), **ISO 19115 / OGC** (`26`), **JORC 2012 / NI 43-101** (`28`). |

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** All projects in this directory are published under the authorship, supervision, and license of the **luchoxiii/Data-Engineering** repository (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`).
