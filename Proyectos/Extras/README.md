# Proyectos Extras Multi-Nivel y Verticales — Portafolio de Data Engineering (`16`–`29`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **14 proyectos complementarios y de especialización (`16`–`29`)** organizados por **nivel técnico y dominio vertical** dentro de `projects/extras/`: **Avanzado Cloud & Capstone (`16`–`20`)**, **Snowflake ELT (`23`)**, **Microsoft Fabric Lakehouse (`29`)**, **Data Science / Grafos / GraphRAG / NLP (`21`, `22`, `25`)** y **Verticales de Industria (`24`, `26`, `27`, `28` — Finanzas, Geoespacial, Oil & Gas y Minería)**.

Todos los **14 proyectos (`16`–`29`) están implementados, endurecidos y verificados (`497 tests aprobados` con `pytest -W error`, 0 fallos, 0 omitidos, 0 advertencias, 0 hallazgos SAST/compliance)** siguiendo los mismos estándares de ingeniería del portafolio (`01`–`15`): arquitectura desacoplada documentada con ADRs y fronteras de confianza, idempotencia verificada, cumplimiento regulatorio sectorial, controles **OWASP Top 10 (2021) A01–A10 / CWE** y **reproducibilidad en Docker y Podman** (`Containerfile` rootless).

---

## Mapa arquitectónico de subniveles, fronteras y verticales (`extras/`)

```mermaid
flowchart TB
    subgraph L1["Nivel Avanzado Cloud & Capstone (16–20)"]
        P16["16 · E-Commerce Data Lake<br/>S3 → Glue/PySpark → Hive Parquet → Athena"]
        P17["17 · IoT Streaming<br/>Sensores → Kinesis → Lambda → S3 + SNS"]
        P18["18 · Financial Warehouse<br/>S3 COPY → Redshift Star Schema → Spectrum"]
        P19["19 · ML Feature Store<br/>EMR Spark → Point-in-Time RFM + PSI → SageMaker"]
        P20["20 · Enterprise Capstone<br/>Batch + Stream → Medallion + DW + RBAC + IaC"]
    end

    subgraph L2["DW Cloud, Fabric & Especialización IA / Grafos / NLP (21, 22, 23, 25, 29)"]
        P23["23 · Snowflake ELT<br/>Stage → COPY INTO → Streams/Tasks → Dynamic Tables"]
        P29["29 · Microsoft Fabric Lakehouse<br/>OneLake Files/raw → Medallion V-Order → SQL Endpoint & Direct Lake"]
        P21["21 · Neo4j Retail Graph<br/>ETL Idempotente → Neo4j 5 + GDS Recomendador"]
        P22["22 · GraphRAG Neo4j<br/>Vector Index + KG Validado → QA Multi-Salto + Citas"]
        P25["25 · NLP Ticket Triage<br/>PII Masking → SafeJSON Model + HITL Gate"]
    end

    subgraph L3["Verticales de Industria (24, 26, 27, 28)"]
        P24["24 · Finanzas (Market Risk)<br/>VaR/CVaR Zero Look-Ahead · Kupiec · Basilea III"]
        P26["26 · Geoespacial (GIS)<br/>CRS Métrico UTM · Spatial Join · GeoParquet"]
        P27["27 · Energía (Oil & Gas)<br/>Curvas de Arps (soft_l1/AICc) · EUR SPE-PRMS"]
        P28["28 · Minería (Geoestadística)<br/>QA/QC · Variograma · LOOCV Kriging vs IDW · JORC"]
    end

    STD["Estándares Transversales del Portafolio<br/>Parquet/GeoParquet Atómico (OS Lock + Readback) · SQLite WAL WORM<br/>OWASP Top 10 (A01–A10) · Compliance Sectorial · Docker & Podman Rootless"]

    L1 --> STD
    L2 --> STD
    L3 --> STD
```

---

## Catálogo completo de proyectos Extras (`16`–`29`)

| # | Subcarpeta / Proyecto | Nivel / Dominio | Estado | Qué construye | Arquitectura utilizada | Stack principal |
| :-: | :--- | :---: | :---: | :--- | :--- | :--- |
| **16** | [advanced/16-ecommerce-data-lake](advanced/16-ecommerce-data-lake/README.md) | Avanzado (Cloud) | ✅ Implementado (`34 passed`) | Data Lake e-commerce en Parquet particionado (`snapshot`/`incremental`), Glue/Athena DDL, cuarentena PII-safe, RBAC, auditoría WORM y matriz OWASP A01–A10 (`34 passed`). | **Serverless Data Lake (S3 Raw → Glue/PySpark → S3 Curated Parquet → Athena)**. | AWS S3, AWS Glue, PySpark, PyArrow/Parquet, Athena |
| **17** | [advanced/17-iot-streaming](advanced/17-iot-streaming/README.md) | Avanzado (Streaming) | ✅ Implementado (`27 passed`) | Simulador determinista de 100 sensores IoT con ventanas por `(sensor, métrica)`, piso de variabilidad Z-score, DLQ, Parquet, RBAC y OWASP A01–A10 (`27 passed`). | **Serverless Event-Driven Streaming (Sensores → Kinesis → Lambda → S3 + SNS)**. | Amazon Kinesis, AWS Lambda, S3, SNS, PyArrow, Python |
| **18** | [advanced/18-financial-warehouse](advanced/18-financial-warehouse/README.md) | Avanzado (DW) | ✅ Implementado (`27 passed`) | DW financiero Kimball (`dim_account`, `dim_security`, `dim_date`, `fct_ledger_entries`) con reemplazo atómico de asientos, reconciliación por asiento SOX, Redshift `COPY`/Spectrum y OWASP A01–A10 (`27 passed`). | **Cloud Analytical DW (S3 → Redshift COPY → Star Schema → Spectrum/BI)**. | Amazon Redshift, S3, Spectrum, SQL, Decimal, Python |
| **19** | [advanced/19-ml-feature-engineering](advanced/19-ml-feature-engineering/README.md) | Avanzado (MLOps) | ✅ Implementado (`28 passed`) | Pipeline distribuido RFM/temporales con *point-in-time join* (`as_of_ts`), deduplicación por `event_id`, cortes offline por timestamp completo, drift PSI, RBAC y OWASP A01–A10 (`28 passed`). | **Distributed Feature Pipeline (S3 → EMR/Spark → SageMaker Feature Store → ML)**. | AWS EMR, Apache Spark, PySpark, SageMaker Feature Store, Parquet |
| **20** | [advanced/20-enterprise-capstone](advanced/20-enterprise-capstone/README.md) | Avanzado (Capstone) | ✅ Implementado (`35 passed`) | Plataforma empresarial Batch + Streaming con watermarks por partición, cantidades enteras estrictas, Medallion Parquet, RBAC, WORM, SOC 2/ISO 27001/PCI-DSS y OWASP A01–A10 (`35 passed`). | **Unified Enterprise Platform (Batch/Stream → Lakehouse → DW → BI + IaC/CI/CD)**. | AWS/Azure/GCP, Spark, Kafka, Airflow, dbt, Terraform |
| **21** | [data-science/21-neo4j-retail-graph](data-science/21-neo4j-retail-graph/README.md) | Especialización (Grafos) | ✅ Implementado (`24 passed`) | Modelado de compras en grafo, validación ISO-4217 estricta, recomendación híbrida por Jaccard/Cross-Sell/PageRank y comunidades Louvain (`24 passed`). | **Graph Analytics Pipeline (ETL Idempotente → Neo4j 5 → GDS Jaccard/Louvain/PageRank)**. | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](data-science/22-graphrag-neo4j/README.md) | Especialización (IA/Grafos) | ✅ Implementado (`26 passed`) | Preguntas multi-salto combinando Neo4j 5 Vector Index y grafo validado con evaluación simétrica (`chunk`/`entity`/`multihop` bajo mismo `top_k`) (`26 passed`). | **Hybrid GraphRAG (Extracción Validada → Neo4j 5 Vector Index + KG → Retrieval Multi-Salto)**. | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | [snowflake/23-snowflake-elt](snowflake/23-snowflake-elt/README.md) | Semi-Senior (DW Cloud) | ✅ Implementado (`25 passed`) | ELT incremental Snowflake (`STAGE`/`COPY INTO`, Streams CDC, Tasks DAG, cuarentena JSON no-objeto, Dynamic Tables), gobernanza Snowflake, RBAC y OWASP A01–A10 (`25 passed`). | **Modern Cloud ELT (Stage → COPY INTO → Streams/Tasks → Quarantine + Dynamic Tables)**. | Snowflake, SQL, Python (`snowflake-connector-python`), Parquet |
| **24** | [finanzas/24-market-risk-backtesting](finanzas/24-market-risk-backtesting/README.md) | Vertical (Finanzas) | ✅ Implementado (`54 passed`) | Calidad OHLCV, retornos logarítmicos, VaR/CVaR sin *look-ahead*, drawdown con capital inicial `1.0`, Kupiec POF, Basilea III / FRTB / BCBS 239 y OWASP A01–A10 (`54 passed`). | **Quant Risk & Backtesting Pipeline (Validación → Series Parquet → Motor VaR/CVaR/Kupiec)**. | Python, Pandas, NumPy, SciPy, PyArrow/Parquet, SQLite WAL |
| **25** | [data-science/25-nlp-ticket-classification](data-science/25-nlp-ticket-classification/README.md) | Especialización (NLP) | ✅ Implementado (`32 passed`) | Clasificación de tickets en español con enmascaramiento PII pre-ML, split `group_stratified` global sin fuga, verificación SHA-256 (`CWE-502`) y auditoría WAL (`32 passed`). | **Governed NLP Pipeline (PII Masking → TF-IDF + LogReg Calibrada → Triage + WORM Audit)**. | Python, `scikit-learn`, `joblib`, JSON Schema, SQLite WAL, Rust |
| **26** | [geoespacial/26-geospatial-pipeline](geoespacial/26-geospatial-pipeline/README.md) | Vertical (GIS) | ✅ Implementado (`54 passed`) | Validación geométrica (`make_valid`), CRS métrico estricto (metros `factor=1.0`), *spatial join* inclusivo de bordes con desempate determinista, GeoParquet y OWASP A01–A10 (`54 passed`). | **Spatial ETL Pipeline (Validación CRS → Reproyección → Spatial Join → GeoParquet)**. | GeoPandas, Shapely, `pyproj`, GeoParquet, SQLite WAL |
| **27** | [energia/27-oil-gas-decline-curves](energia/27-oil-gas-decline-curves/README.md) | Vertical (Oil & Gas) | ✅ Implementado (`32 passed`) | Curvas de Arps por pozo (`soft_l1` + AICc), validación de calendario mensual y coherencia cierre/caudal, EUR SPE-PRMS (`P90`/`P50`/`P10`) y Parquet (`32 passed`). | **Reservoir Analytics & DCA Pipeline (ETL → Arps Robust Fit `soft_l1` + AICc → EUR SPE-PRMS + WORM Audit)**. | Python, SciPy, NumPy, Pandas, PyArrow/Parquet, SQLite WAL, Rust |
| **28** | [mineria/28-mining-grade-model](mineria/28-mining-grade-model/README.md) | Vertical (Minería) | ✅ Implementado (`57 passed`) | QA/QC estricto (límites de collar, controles obligatorios, sesgo individual CRM, surveys), variograma reajustado por fold LOOCV sin fuga, Kriging vs IDW, JORC/NI 43-101 y OWASP A01–A10 (`57 passed`). | **Geostatistical Modeling Pipeline (QA/QC → Variograma → Kriging/IDW → Tonelaje-Ley)**. | Python, SciPy (`cKDTree`, `curve_fit`), NumPy, Pandas, Parquet |
| **29** | [fabric/29-microsoft-fabric-lakehouse](fabric/29-microsoft-fabric-lakehouse/README.md) | Especialización (Fabric) | ✅ Implementado (`29 passed`) | Lakehouse Medallion sencillo en Microsoft Fabric (OneLake `Files/raw/` → Bronze/Silver/Gold Delta V-Order → SQL Analytics Endpoint y Direct Lake) con motor local atómico + `manifest.json` y OWASP A01–A10 (`29 passed`). | **OneLake Medallion Lakehouse (Files/Raw → Bronze/Silver/Gold V-Order → SQL Endpoint & Direct Lake)**. | Microsoft Fabric, OneLake, PySpark, T-SQL, Direct Lake, PyArrow, SQLite WAL, Rust |
| | **Total Extras (`16`–`29`)** | **14/14 activos** | **✅ 497 passed** | **0 fallos · 0 omitidos · 0 advertencias (`pytest -W error`) · 0 hallazgos SAST/compliance · 14/14 `.ps1` válidos AST** | **Docker & Podman OCI rootless (`USER appuser`)** | **AWS · Azure/Fabric · Snowflake · Neo4j · GIS · Quant · Oil & Gas · Mining** |

---

## Estructura de carpetas dentro de `projects/extras/`

```text
projects/extras/
├── README.md
├── README.en.md
├── LICENSE
├── advanced/          # 16–20 (✅): E-Commerce, IoT, Financial DW, ML Features, Capstone
├── snowflake/         # 23 (✅): ELT incremental en Snowflake
├── fabric/            # 29 (✅): Microsoft Fabric OneLake Medallion & Direct Lake
├── data-science/      # 21 (✅), 22 (✅), 25 (✅): Neo4j Graph, GraphRAG, NLP Tickets
├── finanzas/          # 24 (✅): Market Risk & Backtesting
├── geoespacial/       # 26 (✅): GIS & GeoParquet
├── energia/           # 27 (✅): Oil & Gas Decline Curves (Arps + SPE-PRMS EUR)
└── mineria/           # 28 (✅): Geostatistics & Mining Grade Model
```

- **Guía de Especialización Data Science (`21`, `22`, `25`):** [Español](data-science/README.md) | [English](data-science/README.en.md) | [MIT License](data-science/LICENSE)
- **Guía de Vertical Energía (`27`):** [Español](energia/README.md) | [English](energia/README.en.md) | [MIT License](energia/LICENSE)

---

## Guía rápida de salidas y posibles escenarios (`16`–`28`)

Cada proyecto incluye en su README una sección detallada (`## Salidas del Pipeline y Posibles Escenarios`) con el catálogo exacto de archivos/tablas generados, ejemplo real de `--json-summary` y tabla completa de códigos de salida:

| # | Salidas principales generadas | Posibles estados / escenarios clave | Códigos de salida CLI |
| :-: | :--- | :--- | :---: |
| **16** | Hive Parquet (`year=YYYY/month=MM/orders.parquet`), DLQ Parquet, catálogo SQLite WAL + WORM, `--json-summary` | `snapshot` (poda particiones obsoletas; vacío = `0` filas) vs `incremental` (merge por `order_id`), cuarentena PII/CWE-1236, bloqueo *fail-closed* `cloud`. | `0` OK · `1` error/fail-closed · `2` CLI |
| **17** | Parquet particionado de telemetría/alertas, DLQ, SQLite WAL WORM, `--json-summary` | Alertas `ROLLING_ZSCORE` (incl. salto post-flatline por `METRIC_STD_FLOORS`), ventanas aisladas por `(sensor_id, metric)`, eventos tardíos, SSRF bloqueado. | `0` OK · `1` error/fail-closed · `2` CLI |
| **18** | Star Schema SQLite WAL (`dim_*`, `fct_ledger_entries`), Parquet atómico, `JournalReconciliationReport`, `--json-summary` | Balance exacto `0.00` global y por `journal_id`, reemplazo atómico de asientos corregidos sin líneas huérfanas, cuarentena de asientos desbalanceados. | `0` OK · `1` error/desbalance · `2` CLI |
| **19** | Offline Parquet por timestamp completo (`customer_rfm_YYYYMMDDTHHMMSS_ffffffZ.parquet`), Online Feature Store SQLite WAL WORM, CSV opcional, `--json-summary` | Cortes intra-día (`02:00`/`03:00`) sin sobrescritura, `duplicate_events_dropped`, cero fuga futura, drift PSI `STABLE` / `MODERATE` / `SIGNIFICANT`. | `0` OK · `1` error/fail-closed · `2` CLI |
| **20** | Medallion Bronze/Silver/Gold Parquet, Kimball DW SQLite WAL WORM, reporte FinOps/SLO, `--json-summary` | SLO `HEALTHY` / `BREACHED` / `NO_DATA`, watermarks por partición (`min` consolidado), cantidades no enteras/`bool` a DLQ, bloqueo Luhn PAN y RBAC. | `0` OK · `1` error/RBAC · `2` CLI |
| **21** | CSVs sanitizados (`recommendations.csv`, `communities.csv`, `quarantine.csv`), `graph_metrics.json`, SQLite WORM, grafo Neo4j 5 | Motor `memory` vs `neo4j` (GDS o fallback Cypher), rechazo `"USDX"` fuera de ISO-4217, cascada híbrida 3 etapas (incl. *cold-start*), `num_customers=0` rechazado. | `0` OK · `1` error |
| **22** | `evaluation_report.csv` (13 cols), `kg_triples.csv`, `graphrag_summary.json`, `graphrag_quarantine.csv`, SQLite WORM, Neo4j 5 Vector + KG | `ANSWERED` con citas fieles vs `INSUFFICIENT_EVIDENCE`, comparación simétrica Vector vs Híbrido (`chunk`/`entity`/`multihop` bajo igual `top_k`), bloqueo OWASP LLM01. | `0` OK · `1` error |
| **23** | Silver/Gold Parquet atómico, SQLite WAL (Stage, Raw, CDC Stream, Silver, Dynamic Table, Quarantine, WORM), `--json-summary` | `COPY INTO` con cuarentena `JSON_NOT_OBJECT` / `MALFORMED_JSON` / Luhn PAN continuando filas válidas, re-ejecución CDC idempotente (`0` cambios), *fail-closed* `cloud`. | `0` OK · `1` error/fail-closed · `2` CLI |
| **24** | `market_risk_backtest.parquet`, `backtest_summary.csv`, `price_quarantine.csv`, `market_risk_summary.json`, SQLite WAL WORM | Zonas Basilea III `GREEN` / `YELLOW` / `RED`, Kupiec POF `ACCEPT_MODEL` / `REJECT_MODEL`, drawdown con capital inicial `1.0`, spikes `>35%` marcados. | `0` OK · `1` error/parámetros |
| **25** | `ticket_classifier.json` + `model_manifest.json` (`SHA-256`, cero pickle), `triage_predictions.csv`, `nlp_summary.json`, SQLite WAL WORM | `auto_routed` vs `manual_review` (compuerta HITL), split `group_stratified` global sin fuga entre clases, rechazo `CWE-502` ante artefacto manipulado o `.pkl`/`.joblib`. | `0` OK · `1` error |
| **26** | `coverage_incidents.geoparquet`, `district_coverage_summary.csv`, `spatial_quarantine.csv`, `geospatial_summary.json`, SQLite WAL WORM | Reparación geométrica `make_valid` vs cuarentena, *spatial join* `intersects` inclusivo de bordes con desempate `(incident_id, district_id)`, rechazo CRS no métrico (`EPSG:2263`). | `0` OK · `1` error/CRS inválido |
| **27** | `well_forecasts.parquet`, `dca_well_summary.csv`, `dca_alerts.csv`, `dca_quarantine.csv`, `dca_summary.json`, SQLite WAL WORM / PostgreSQL 16 | Selección AICc Exponencial vs Hiperbólica Modificada, EUR `P90 < P50 < P10`, cierre válido (`days=0, rates=0`) vs cuarentena `ZERO_DAYS_POSITIVE_RATE` y calendario mensual. | `0` OK · `1` error |
| **28** | `block_model_3d.parquet`, `grade_tonnage_curve.csv`, `qaqc_quarantine.csv`, `mining_summary.json`, SQLite WAL WORM | QA/QC `PASS` / `FAIL` (sesgo CRM medio o individual `>10%`) / `INSUFFICIENT_EVIDENCE` (0 controles), `ASSAY_EXCEEDS_COLLAR_DEPTH`, LOOCV Kriging vs IDW sin fuga de variograma. | `0` OK · `1` error |
| **29** | `Tables/silver_sales_vN.parquet`, `Tables/gold_daily_sales_vN.parquet`, `Tables/manifest.json`, `sales_quarantine.csv`, `fabric_sql_endpoint.db` (WORM), `--json-summary` | Medallion OneLake idempotente (`reconciliation_delta == 0.0`), rollback atómico en fallo Gold conservando `manifest.json`, bloqueo *fail-closed* `EXECUTION_MODE=fabric` y RBAC. | `0` OK · `1` error/RBAC · `2` CLI |

---

## Gobernanza, Cumplimiento Regulatorio y Seguridad OWASP Top 10 (2021)

Cada uno de los 9 proyectos avanzados y verticales (`16`–`20`, `23`, `24`, `26`, `28`) incorpora **documentación arquitectónica con diagramas de fronteras de confianza + 4 ADRs**, matriz de **cumplimiento regulatorio por dominio** y controles verificados en `src/*/security.py` + `tests/test_security.py` cubriendo **OWASP Top 10 (2021) A01–A10**:

| Categoría OWASP / Marco | Controles verificados en código y tests (`16`–`20`, `23`, `24`, `26`, `28`) |
| :--- | :--- |
| **A01 · Broken Access Control (`CWE-22`, `CWE-59`, `CWE-285`)** | RBAC *Deny-by-Default* por dominio (`RBAC_POLICY` + `authorize_action`), contención estricta `safe_subpath` (`is_relative_to`) y bloqueo acumulativo de *symlinks* (`is_symlink`). |
| **A02 · Cryptographic Failures (`CWE-319`, `CWE-798`)** | Pseudonimización PII `SHA-256`, bloqueo Luhn anti-PAN y redacción en cuarentena/DLQ (`redact_pii_text`), `scan_for_secrets`, KMS/TLS 1.2+ en Terraform/Cloud. |
| **A03 · Injection (`CWE-78`, `CWE-89`, `CWE-1236`)** | SQL parametrizado + `validate_sql_identifier`, sanitización CSV anti-fórmulas (`sanitize_csv_value` con fallback/Rust), `[ValidatePattern]` en scripts `.ps1`. |
| **A04–A07 · Design, Config, Components & Auth** | Contratos estrictos (`Decimal` financiero, *zero data leakage* / *zero look-ahead*, *fail-closed* en modo `cloud`), `Containerfile` OCI *rootless* (`USER appuser`, `--read-only`, `--cap-drop ALL`), IAM/OIDC mínimo privilegio. |
| **A08 · Software & Data Integrity (`CWE-208`)** | Escritura Parquet/GeoParquet atómica (`.tmp` + *readback* + lock exclusivo SO `msvcrt`/`fcntl`), verificación `verify_file_sha256` en tiempo constante (`hmac.compare_digest`). |
| **A09 · Security Logging & Monitoring (`CWE-117`)** | Logging UTC a `stderr`, neutralización CRLF (`sanitize_log_text`) y bitácora inmutable **SQLite WAL WORM** (`BEFORE UPDATE` / `BEFORE DELETE -> ABORT`). |
| **A10 · SSRF (`CWE-918`)** | `validate_outbound_url` exige HTTPS, bloquea credenciales embebidas, `localhost`/`.internal`/`.local`, IPs privadas/loopback/metadata (`169.254.169.254`) y DNS *rebinding*. |
| **Cumplimiento Sectorial** | **GDPR** (`16`, `19`, `20`, `23`, `24`, `26`, `28`), **PCI-DSS v4.0** (`16`, `18`, `19`, `20`, `23`, `24`), **IEC 62443 / NIST 800-82 / SOC 2** (`17`, `20`), **SOX 404** (`18`), **EU AI Act / NIST AI RMF** (`19`), **ISO 27001** (`20`), **Snowflake Governance** (`23`), **Basel III / FRTB / BCBS 239 / SR 11-7** (`24`), **ISO 19115 / OGC** (`26`), **JORC 2012 / NI 43-101** (`28`). |

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Todos los proyectos de este directorio están publicados bajo la autoría, supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`).
