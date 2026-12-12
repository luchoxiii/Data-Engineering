# Multi-Level & Domain Extra Projects — Data Engineering Portfolio (`16`–`28`)

> **Idioma / Language:** [Español](README.md) | **English**

Collection of **13 complementary and domain-specialized projects (`16`–`28`)** organized by **technical tier and industry vertical** inside `projects/extras/`: **Advanced Cloud & Capstone (`16`–`20`)**, **Snowflake ELT (`23`)**, **Data Science / Graphs / GraphRAG / NLP (`21`, `22`, `25`)**, and **Industry Verticals (`24`, `26`, `27`, `28` — Finance, Geospatial, Oil & Gas, and Mining)**.

Every project in this directory follows the same engineering standards as `01`–`15`: decoupled architecture, verified idempotency, data quality & governance, **OWASP Top 10 / CWE** security controls, strict automated testing (`pytest -W error`), and **Docker + Podman reproducibility** (`Containerfile` rootless).

---

## Sub-Levels & Verticals Map (`extras/`)

```mermaid
flowchart TB
    ROOT["projects/extras/ (16–28)"]
    ADV["advanced/ (16–20)<br/>E-Commerce Data Lake · IoT Streaming<br/>Financial DW · ML Features · Capstone"]
    SNW["snowflake/ (23)<br/>Incremental ELT with COPY INTO,<br/>Streams, Tasks & Dynamic Tables"]
    DS["data-science/ (21, 22, 25)<br/>Neo4j Retail Graph · GraphRAG<br/>NLP Ticket Classification"]
    FIN["finanzas/ (24)<br/>Market Risk (VaR/CVaR/Kupiec) & Backtesting"]
    GEO["geoespacial/ (26)<br/>GIS Pipeline (GeoPandas/GeoParquet)"]
    ENG["energia/ (27)<br/>Oil & Gas Arps Decline Curves & EUR"]
    MIN["mineria/ (28)<br/>Drillhole QA/QC, Variogram & Kriging"]

    ROOT --> ADV
    ROOT --> SNW
    ROOT --> DS
    ROOT --> FIN
    ROOT --> GEO
    ROOT --> ENG
    ROOT --> MIN
```

---

## Complete Catalog of Extra Projects (`16`–`28`)

| # | Subfolder / Project | Level / Domain | Status | What It Builds | Architecture Used | Core Stack |
| :-: | :--- | :---: | :---: | :--- | :--- | :--- |
| **16** | `advanced/16-ecommerce-data-lake` | Advanced (Cloud) | 🗓️ Roadmap | Processing ~1M e-commerce records into partitioned Parquet queryable via Athena. | **Serverless Data Lake (S3 Raw → Glue/PySpark → S3 Curated Parquet → Athena)**. | AWS S3, AWS Glue, PySpark, Parquet, Athena |
| **17** | `advanced/17-iot-streaming` | Advanced (Streaming) | 🗓️ Roadmap | 100 simulated IoT sensors with real-time anomaly detection, S3 archive, and SNS alerting. | **Serverless Event-Driven Streaming (Sensors → Kinesis → Lambda → S3 + SNS)**. | Amazon Kinesis, AWS Lambda, S3, SNS, Python |
| **18** | `advanced/18-financial-warehouse` | Advanced (DW) | 🗓️ Roadmap | Dimensional financial DW with S3 `COPY`, Spectrum external queries, and `DISTKEY`/`SORTKEY` tuning. | **Cloud Analytical DW (S3 → Redshift COPY → Star Schema → Spectrum/BI)**. | Amazon Redshift, S3, Spectrum, SQL, BI |
| **19** | `advanced/19-ml-feature-engineering` | Advanced (MLOps) | 🗓️ Roadmap | Distributed RFM/temporal feature pipeline preventing data leakage into a Feature Store. | **Distributed Feature Pipeline (S3 → EMR/Spark → SageMaker Feature Store → ML)**. | AWS EMR, Apache Spark, PySpark, Feature Store |
| **20** | `advanced/20-enterprise-capstone` | Advanced (Capstone) | 🗓️ Roadmap | End-to-end enterprise platform combining batch, streaming, DW, IaC, CI/CD, and monitoring. | **Unified Enterprise Platform (Batch/Stream → Lakehouse → DW → BI + IaC/CI/CD)**. | AWS/Azure/GCP, Spark, Kafka, Airflow, dbt, Terraform |
| **21** | [data-science/21-neo4j-retail-graph](data-science/21-neo4j-retail-graph/README.en.md) | Specialization (Graphs) | ✅ Implemented | Purchase graph modeling, hybrid Jaccard/Cross-Sell/PageRank recommendations, and Louvain communities (`20 passed`). | **Graph Analytics Pipeline (Idempotent ETL → Neo4j 5 → GDS Jaccard/Louvain/PageRank)**. | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](data-science/22-graphrag-neo4j/README.en.md) | Specialization (AI/Graphs) | ✅ Implemented | Multi-hop QA combining Neo4j 5 Vector Index and schema-validated knowledge graph with citations & eval (`21 passed`). | **Hybrid GraphRAG (Validated Extraction → Neo4j 5 Vector Index + KG → Multi-Hop Retrieval)**. | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | `snowflake/23-snowflake-elt` | Semi-Senior (Cloud DW) | 🗓️ Roadmap | Incremental Snowflake ELT using `COPY INTO`, Streams, Tasks, quarantine, and Dynamic Tables. | **Modern Cloud ELT (Stage → COPY INTO → Streams/Tasks → Quarantine + Dynamic Tables)**. | Snowflake, SQL, Python (`snowflake-connector-python`) |
| **24** | `finanzas/24-market-risk-backtesting` | Vertical (Finance) | 🗓️ Roadmap | Price DQ, VaR/CVaR/drawdown calculation, zero look-ahead backtesting, and Kupiec test. | **Quant Risk & Backtesting Pipeline (Validation → Parquet Series → VaR/Kupiec Engine)**. | Python, Pandas, NumPy, SciPy, Parquet |
| **25** | `data-science/25-nlp-ticket-classification` | Specialization (NLP) | 🗓️ Roadmap | Spanish support ticket classifier with PII masking and low-confidence manual review routing. | **Governed NLP Pipeline (PII Masking → TF-IDF + Logistic Regression → Triage)**. | Python, `scikit-learn`, `joblib`, PII Masking |
| **26** | `geoespacial/26-geospatial-pipeline` | Vertical (GIS) | 🗓️ Roadmap | Metric CRS validation/reprojection, spatial joins, and emergency service coverage analysis. | **Spatial ETL Pipeline (CRS Validation → Reprojection → Spatial Join → GeoParquet)**. | GeoPandas, Shapely, `pyproj`, GeoParquet |
| **27** | `energia/27-oil-gas-decline-curves` | Vertical (Oil & Gas) | 🗓️ Roadmap | Per-well Arps decline curve fitting, probabilistic EUR (`P90`/`P50`/`P10`), and underperformance alerts. | **Reservoir Analytics Pipeline (Production → Robust Arps Fit → Probabilistic EUR)**. | Python, SciPy (robust least squares), Pandas |
| **28** | `mineria/28-mining-grade-model` | Vertical (Mining) | 🗓️ Roadmap | Drillhole QA/QC, experimental variogram, Ordinary Kriging vs IDW, and grade-tonnage curve. | **Geostatistical Modeling Pipeline (QA/QC → Variogram → Kriging/IDW → Grade-Tonnage)**. | Python, SciPy (`cKDTree`, `curve_fit`), Pandas |

---

## Folder Structure inside `projects/extras/`

```text
projects/extras/
├── README.md
├── README.en.md
├── LICENSE
├── advanced/          # 16–20: E-Commerce, IoT, Financial DW, ML Features, Capstone
├── snowflake/         # 23: Incremental Snowflake ELT
├── data-science/      # 21 (✅), 22 (✅), 25: Neo4j Graph, GraphRAG, NLP Tickets
├── finanzas/          # 24: Market Risk & Backtesting
├── geoespacial/       # 26: GIS & GeoParquet
├── energia/           # 27: Oil & Gas Decline Curves
└── mineria/           # 28: Geostatistics & Mining Grade Model
```

- **Data Science Specialization Guide (`21`, `22`, `25`):** [English](data-science/README.en.md) | [Español](data-science/README.md) | [MIT License](data-science/LICENSE)

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** All projects in this directory are published under the authorship, supervision, and license of the **luchoxiii/Data-Engineering** repository (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`).
