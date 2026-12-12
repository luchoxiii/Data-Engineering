# Proyectos Extras Multi-Nivel y Verticales — Portafolio de Data Engineering (`16`–`28`)

> **Idioma / Language:** **Español** | [English](README.en.md)

Colección de **13 proyectos complementarios y de especialización (`16`–`28`)** organizados por **nivel técnico y dominio vertical** dentro de `projects/extras/`: **Avanzado Cloud & Capstone (`16`–`20`)**, **Snowflake ELT (`23`)**, **Data Science / Grafos / GraphRAG / NLP (`21`, `22`, `25`)** y **Verticales de Industria (`24`, `26`, `27`, `28` — Finanzas, Geoespacial, Oil & Gas y Minería)**.

Todos los proyectos de esta sección siguen los mismos estándares de ingeniería del portafolio (`01`–`15`): arquitectura desacoplada, idempotencia verificada, calidad/gobernanza de datos, controles **OWASP Top 10 / CWE**, pruebas estrictas (`pytest -W error`) y **reproducibilidad en Docker y Podman** (`Containerfile` rootless).

---

## Mapa de subniveles y verticales (`extras/`)

```mermaid
flowchart TB
    ROOT["projects/extras/ (16–28)"]
    ADV["advanced/ (16–20)<br/>E-Commerce Data Lake · IoT Streaming<br/>Financial DW · ML Features · Capstone"]
    SNW["snowflake/ (23)<br/>ELT Incremental con COPY INTO,<br/>Streams, Tasks y Dynamic Tables"]
    DS["data-science/ (21, 22, 25)<br/>Neo4j Retail Graph · GraphRAG<br/>NLP Ticket Classification"]
    FIN["finanzas/ (24)<br/>Market Risk (VaR/CVaR/Kupiec) & Backtesting"]
    GEO["geoespacial/ (26)<br/>GIS Pipeline (GeoPandas/GeoParquet)"]
    ENG["energia/ (27)<br/>Oil & Gas Arps Decline Curves & EUR"]
    MIN["mineria/ (28)<br/>QA/QC Sondajes, Variograma & Kriging"]

    ROOT --> ADV
    ROOT --> SNW
    ROOT --> DS
    ROOT --> FIN
    ROOT --> GEO
    ROOT --> ENG
    ROOT --> MIN
```

---

## Catálogo completo de proyectos Extras (`16`–`28`)

| # | Subcarpeta / Proyecto | Nivel / Dominio | Estado | Qué construye | Arquitectura utilizada | Stack principal |
| :-: | :--- | :---: | :---: | :--- | :--- | :--- |
| **16** | `advanced/16-ecommerce-data-lake` | Avanzado (Cloud) | 🗓️ Roadmap | Procesamiento de ~1M registros de e-commerce hacia Parquet particionado consultable en Athena. | **Serverless Data Lake (S3 Raw → Glue/PySpark → S3 Curated Parquet → Athena)**. | AWS S3, AWS Glue, PySpark, Parquet, Athena |
| **17** | `advanced/17-iot-streaming` | Avanzado (Streaming) | 🗓️ Roadmap | Simulación de 100 sensores IoT con detección de anomalías en tiempo real, histórico S3 y alertas SNS. | **Serverless Event-Driven Streaming (Sensores → Kinesis → Lambda → S3 + SNS)**. | Amazon Kinesis, AWS Lambda, S3, SNS, Python |
| **18** | `advanced/18-financial-warehouse` | Avanzado (DW) | 🗓️ Roadmap | Data Warehouse financiero dimensional con carga `COPY`, Spectrum y optimización `DISTKEY`/`SORTKEY`. | **Cloud Analytical DW (S3 → Redshift COPY → Star Schema → Spectrum/BI)**. | Amazon Redshift, S3, Spectrum, SQL, BI |
| **19** | `advanced/19-ml-feature-engineering` | Avanzado (MLOps) | 🗓️ Roadmap | Pipeline distribuido de features RFM/temporales sin *data leakage* hacia Feature Store. | **Distributed Feature Pipeline (S3 → EMR/Spark → SageMaker Feature Store → ML)**. | AWS EMR, Apache Spark, PySpark, Feature Store |
| **20** | `advanced/20-enterprise-capstone` | Avanzado (Capstone) | 🗓️ Roadmap | Plataforma empresarial integral batch + streaming + DW + IaC + CI/CD + monitoreo. | **Unified Enterprise Platform (Batch/Stream → Lakehouse → DW → BI + IaC/CI/CD)**. | AWS/Azure/GCP, Spark, Kafka, Airflow, dbt, Terraform |
| **21** | [data-science/21-neo4j-retail-graph](data-science/21-neo4j-retail-graph/README.md) | Especialización (Grafos) | ✅ Implementado | Modelado de compras en grafo, recomendación híbrida por Jaccard/Cross-Sell/PageRank y comunidades Louvain (`20 passed`). | **Graph Analytics Pipeline (ETL Idempotente → Neo4j 5 → GDS Jaccard/Louvain/PageRank)**. | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](data-science/22-graphrag-neo4j/README.md) | Especialización (IA/Grafos) | ✅ Implementado | Preguntas multi-salto combinando Neo4j 5 Vector Index y grafo de conocimiento validado con citas y evaluación (`21 passed`). | **Hybrid GraphRAG (Extracción Validada → Neo4j 5 Vector Index + KG → Retrieval Multi-Salto)**. | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | `snowflake/23-snowflake-elt` | Semi-Senior (DW Cloud) | 🗓️ Roadmap | Pipeline ELT incremental en Snowflake con `COPY INTO`, Streams, Tasks, cuarentena y Dynamic Tables. | **Modern Cloud ELT (Stage → COPY INTO → Streams/Tasks → Quarantine + Dynamic Tables)**. | Snowflake, SQL, Python (`snowflake-connector-python`) |
| **24** | `finanzas/24-market-risk-backtesting` | Vertical (Finanzas) | 🗓️ Roadmap | Calidad de precios, cálculo VaR/CVaR/drawdown, backtesting sin *look-ahead bias* y test de Kupiec. | **Quant Risk & Backtesting Pipeline (Validación → Series Parquet → Motor VaR/Kupiec)**. | Python, Pandas, NumPy, SciPy, Parquet |
| **25** | `data-science/25-nlp-ticket-classification` | Especialización (NLP) | 🗓️ Roadmap | Clasificación de tickets en español con enmascaramiento PII y derivación manual por baja confianza. | **Governed NLP Pipeline (PII Masking → TF-IDF + Regresión Logística → Triage)**. | Python, `scikit-learn`, `joblib`, PII Masking |
| **26** | `geoespacial/26-geospatial-pipeline` | Vertical (GIS) | 🗓️ Roadmap | Validación/reproyección CRS métrica, joins espaciales y análisis de cobertura de emergencias. | **Spatial ETL Pipeline (Validación CRS → Reproyección → Spatial Join → GeoParquet)**. | GeoPandas, Shapely, `pyproj`, GeoParquet |
| **27** | `energia/27-oil-gas-decline-curves` | Vertical (Oil & Gas) | 🗓️ Roadmap | Ajuste de curvas de Arps por pozo, estimación EUR (`P90`/`P50`/`P10`) y alertas de bajo desempeño. | **Reservoir Analytics Pipeline (Producción → Arps Robust Fit → EUR Probabilístico)**. | Python, SciPy (mínimos cuadrados robustos), Pandas |
| **28** | `mineria/28-mining-grade-model` | Vertical (Minería) | 🗓️ Roadmap | QA/QC de sondajes, variograma experimental, Kriging Ordinario vs IDW y curva tonelaje-ley. | **Geostatistical Modeling Pipeline (QA/QC → Variograma → Kriging/IDW → Tonelaje-Ley)**. | Python, SciPy (`cKDTree`, `curve_fit`), Pandas |

---

## Estructura de carpetas dentro de `projects/extras/`

```text
projects/extras/
├── README.md
├── README.en.md
├── LICENSE
├── advanced/          # 16–20: E-Commerce, IoT, Financial DW, ML Features, Capstone
├── snowflake/         # 23: ELT incremental en Snowflake
├── data-science/      # 21 (✅), 22 (✅), 25: Neo4j Graph, GraphRAG, NLP Tickets
├── finanzas/          # 24: Market Risk & Backtesting
├── geoespacial/       # 26: GIS & GeoParquet
├── energia/           # 27: Oil & Gas Decline Curves
└── mineria/           # 28: Geostatistics & Mining Grade Model
```

- **Guía de Especialización Data Science (`21`, `22`, `25`):** [Español](data-science/README.md) | [English](data-science/README.en.md) | [MIT License](data-science/LICENSE)

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Todos los proyectos de este directorio están publicados bajo la autoría, supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**[MIT License](LICENSE)** — `Copyright (c) 2026 Lucho (@luchoxiii)`).
