# Portfólio de Data Engineering — 28 Projetos

> **Idioma / Language:** [Español](readme.md) | [English](README.en.md) | [Français](README.fr.md) | **Português**

![Data Engineering](https://img.shields.io/badge/Área-Data%20Engineering-1565C0)
![Projetos](https://img.shields.io/badge/Projetos-28%2F28%20(100%25%20Ativos)-2E7D32)
![Tests](https://img.shields.io/badge/pytest-874%20passed%20%7C%200%20warnings-2E7D32)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Rust](https://img.shields.io/badge/Rust-portfolio__fast__core%20%7C%20orjson-DEA584?logo=rust&logoColor=black)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP%20%7C%20Databricks-orange)
![Containers](https://img.shields.io/badge/OCI-Docker%20%26%20Podman-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

Coleção abrangente de **28 projetos práticos de Data Engineering**, estruturados do **Nível Júnior ao Sênior** mais uma seção **Extras multinível e verticais de indústria (`16`–`28`)**. Cada projeto evolui de uma execução local reproduzível sem custo para uma arquitetura manutenível, observável, segura (**OWASP Top 10 / PCI-DSS / GDPR**), opcionalmente acelerada em **Rust** e com guia passo a passo de integração **Multi-Cloud (`AWS`, `Microsoft Azure` e `Google Cloud Platform`)** via **Docker / Podman** (`Containerfile` OCI *rootless*) e **Terraform**.

> **Status atual do portfólio:** **28/28 projetos implementados e verificados (`01`–`28` — 100% ativos)** com **874 testes automatizados (`pytest -W error`: 0 falhas, 0 avisos)** e **0 achados SAST/compliance**.

---

## Mapa geral do portfólio

```mermaid
flowchart LR
    JR["Nível Júnior (01–05)<br/>✅ 5/5 Implementados · 125 testes<br/>ETL · GCP Lake · ADF · DW · Multi-API"]
    SSR["Nível Pleno / Semi-Senior (06–10)<br/>✅ 5/5 Implementados · 138 testes<br/>Databricks · BigQuery · Spark · Kafka · DataOps"]
    SR["Nível Sênior (11–15)<br/>✅ 5/5 Implementados · 143 testes<br/>Multi-Cloud · Fintech · Governance · DevSecOps · E2E"]
    EX["Extras Multinível (16–28)<br/>✅ 13/13 Implementados · 468 testes<br/>Avançado · Snowflake · Grafos/IA/NLP · Finanças/GIS/Oil&Gas/Mineração"]
    RS["rust_core/ (portfolio_fast_core)<br/>🦀 Aceleração nativa SHA-256 · CRC32 · CWE-1236"]

    JR --> SSR --> SR --> EX
    RS -.-> JR
    RS -.-> SSR
    RS -.-> SR
    RS -.-> EX
```

---

## Status mestre dos 28 projetos

### Nível Júnior (`01`–`05`) — [Ver guia completo Júnior (ES)](projects/junior/README.md) ([EN](projects/junior/README.en.md))

| # | Projeto | Status | Arquitetura principal | Nuvens / Motores | Testes |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **01** | [01-retail-etl](projects/junior/01-retail-etl/README.md) | ✅ Implementado | Batch ETL por camadas + Quarentena + UPSERT | PostgreSQL, Pandas, Rust, AWS/Azure/GCP | ✅ |
| **02** | [02-gcp-data-lake](projects/junior/02-gcp-data-lake/README.md) | ✅ Implementado | Data Lake Multi-Zona (`raw`/`processed`) + ELT | GCP GCS, BigQuery, PyArrow, AWS/Azure | ✅ |
| **03** | [03-azure-data-factory](projects/junior/03-azure-data-factory/README.md) | ✅ Implementado | ELT Orquestrado Cloud-Native Parametrizado | Azure Data Factory, ADLS Gen2, Azure SQL, AWS/GCP | ✅ |
| **04** | [04-retail-data-warehouse](projects/junior/04-retail-data-warehouse/README.md) | ✅ Implementado | Kimball Star Schema + Watermark Incremental | PostgreSQL, SQL, Power BI, AWS/Azure/GCP | ✅ |
| **05** | [05-multi-api-ingestion](projects/junior/05-multi-api-ingestion/README.md) | ✅ Implementado | Hub Fan-In / Adapter + Bulkhead + Anti-SSRF | APIs REST, PostgreSQL, BigQuery, AWS/Azure/GCP | ✅ |
| | **Subtotal Júnior (`01`–`05`)** | **5/5 ativos** | **Docker & Podman OCI rootless** | **OWASP Top 10 / 0 achados** | **102 passed** |

### Nível Pleno / Semi-Senior (`06`–`10`) — [Ver guia completo Semi-Senior (ES)](projects/semi-senior/README.md) ([EN](projects/semi-senior/README.en.md))

| # | Projeto | Status | Arquitetura principal | Nuvens / Motores | Testes |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **06** | [06-databricks-lakehouse](projects/semi-senior/06-databricks-lakehouse/README.md) | ✅ Implementado | Medallion (`Bronze/Silver/Gold`) + Delta ACID + UC | Databricks (AWS/Azure/GCP), Delta Lake, DAB | **16 passed** |
| **07** | [07-bigquery-warehouse](projects/semi-senior/07-bigquery-warehouse/README.md) | ✅ Implementado | Modern Data Stack ELT Dimensional | GCP GCS, BigQuery, dbt, Looker Studio, AWS/Azure | **19 passed** |
| **08** | [08-spark-processing](projects/semi-senior/08-spark-processing/README.md) | ✅ Implementado | Processamento Distribuído (AQE + Salting + Broadcast) | PySpark, Parquet, Polars/Rust, EMR/Databricks/Dataproc | **18 passed** |
| **09** | [09-kafka-gcp-streaming](projects/semi-senior/09-kafka-gcp-streaming/README.md) | ✅ Implementado | Kappa Event-Driven Streaming + DLQ + Janelas | Kafka 3.8 KRaft, GCP Pub/Sub, Dataflow, AWS/Azure | **20 passed** |
| **10** | [10-dataops-orchestration](projects/semi-senior/10-dataops-orchestration/README.md) | ✅ Implementado | DataOps & Orquestração Declarativa + CI/CD | Apache Airflow, dbt, PostgreSQL, Composer/MWAA/Azure | **52 passed** |
| | **Subtotal Semi-Senior (`06`–`10`)** | **5/5 ativos** | **Docker & Podman OCI rootless** | **Multi-Cloud + Governança verificada** | **125 passed** |

### Nível Sênior (`11`–`15`) — [Ver guia completo Sênior (ES)](projects/senior/README.md) ([EN](projects/senior/README.en.md))

| # | Projeto | Status | Arquitetura principal | Nuvens / Motores | Testes |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **11** | [11-multicloud-lakehouse](projects/senior/11-multicloud-lakehouse/README.md) | ✅ Implementado | Multi-Cloud Medallion + UniForm (Delta + Iceberg v2) | AWS S3, Azure ADLS Gen2, GCP GCS, Terraform, FinOps | **29 passed** |
| **12** | [12-fintech-realtime-platform](projects/senior/12-fintech-realtime-platform/README.md) | ✅ Implementado | Kappa Stateful CEP + Delta Ledger + Replay PCI-DSS | Kafka KRaft, Flink 1.19, Delta Lake, BigQuery, Redshift | **38 passed** |
| **13** | [13-enterprise-data-governance](projects/senior/13-enterprise-data-governance/README.md) | ✅ Implementado | Governance Control Plane + Policy-as-Code + GDPR | Great Expectations, Unity Catalog, Purview, Dataplex, AWS | **25 passed** |
| **14** | [14-devsecops-iac](projects/senior/14-devsecops-iac/README.md) | ✅ Implementado | GitOps & Shift-Left DevSecOps Multi-Ambiente + WORM | Terraform, Kubernetes, GitHub Actions OIDC/Trivy, AWS/Azure/GCP | **25 passed** |
| **15** | [15-enterprise-data-platform](projects/senior/15-enterprise-data-platform/README.md) | ✅ Implementado | Plataforma Corporativa Unificada Batch + Streaming | Kafka KRaft, Airflow, dbt 1.11+, Parquet, Terraform, FinOps | **22 passed** |
| | **Subtotal Sênior (`11`–`15`)** | **5/5 ativos** | **Docker & Podman OCI rootless** | **PCI-DSS / GDPR / RBAC / DevSecOps / Terraform** | **139 passed** |

### Extras Multinível e Verticais (`16`–`28`) — [Ver guia completo Extras (ES)](projects/extras/README.md) ([EN](projects/extras/README.en.md))

| # | Subpasta em `projects/extras/` | Nível / Domínio | Status | Stack principal |
| :-: | :--- | :---: | :---: | :--- |
| **16** | [advanced/16-ecommerce-data-lake](projects/extras/advanced/16-ecommerce-data-lake/README.md) | Avançado (Cloud) | ✅ Implementado (`34 passed`) | AWS S3, Glue, PySpark, Parquet, Athena (+ Azure/GCP) |
| **17** | [advanced/17-iot-streaming](projects/extras/advanced/17-iot-streaming/README.md) | Avançado (Streaming) | ✅ Implementado (`27 passed`) | Kinesis, Lambda, S3, SNS, Parquet (+ Azure/GCP) |
| **18** | [advanced/18-financial-warehouse](projects/extras/advanced/18-financial-warehouse/README.md) | Avançado (DW) | ✅ Implementado (`27 passed`) | Redshift, S3 `COPY`, Spectrum, Decimal, SOX (+ Azure/GCP) |
| **19** | [advanced/19-ml-feature-engineering](projects/extras/advanced/19-ml-feature-engineering/README.md) | Avançado (MLOps) | ✅ Implementado (`28 passed`) | EMR, PySpark, Point-in-Time RFM, PSI, SageMaker (+ Azure/GCP) |
| **20** | [advanced/20-enterprise-capstone](projects/extras/advanced/20-enterprise-capstone/README.md) | Avançado (Capstone) | ✅ Implementado (`35 passed`) | Batch + Streaming + Lakehouse + RBAC + Terraform (+ Azure/GCP) |
| **21** | [data-science/21-neo4j-retail-graph](projects/extras/data-science/21-neo4j-retail-graph/README.md) | Especialização (Grafos) | ✅ Implementado (`24 passed`) | Neo4j 5, Cypher, GDS, AuraDB, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](projects/extras/data-science/22-graphrag-neo4j/README.md) | Especialização (IA/Grafos) | ✅ Implementado (`26 passed`) | Neo4j 5 Vector Index, KG, OWASP LLM, Python, Rust |
| **23** | [snowflake/23-snowflake-elt](projects/extras/snowflake/23-snowflake-elt/README.md) | Pleno (DW Cloud) | ✅ Implementado (`25 passed`) | Snowflake (`COPY INTO`, Streams, Tasks, Dynamic Tables · AWS/Azure/GCP) |
| **24** | [finanzas/24-market-risk-backtesting](projects/extras/finanzas/24-market-risk-backtesting/README.md) | Vertical (Finanças) | ✅ Implementado (`54 passed`) | Pandas, NumPy, SciPy (VaR/CVaR/Kupiec/Basileia III), Parquet |
| **25** | [data-science/25-nlp-ticket-classification](projects/extras/data-science/25-nlp-ticket-classification/README.md) | Especialização (NLP) | ✅ Implementado (`32 passed`) | `scikit-learn`, modelo JSON puro (`SHA-256`), PII Masking, HITL |
| **26** | [geoespacial/26-geospatial-pipeline](projects/extras/geoespacial/26-geospatial-pipeline/README.md) | Vertical (GIS) | ✅ Implementado (`54 passed`) | GeoPandas, Shapely, `pyproj` (CRS métrico), GeoParquet |
| **27** | [energia/27-oil-gas-decline-curves](projects/extras/energia/27-oil-gas-decline-curves/README.md) | Vertical (Oil & Gas) | ✅ Implementado (`32 passed`) | SciPy (Arps + EUR SPE-PRMS P90/P50/P10), PostgreSQL 16, Parquet |
| **28** | [mineria/28-mining-grade-model](projects/extras/mineria/28-mining-grade-model/README.md) | Vertical (Mineração) | ✅ Implementado (`56 passed`) | SciPy (`cKDTree`, Variograma, LOOCV Krigagem vs IDW, JORC/NI 43-101) |
| | **Subtotal Extras (`16`–`28`)** | **13/13 ativos** | **✅ 454 passed** | **Docker & Podman OCI rootless · OWASP A01–A10 · 0 achados** |

---

## Estrutura do repositório

```text
Proyectos/
├── readme.md                              # Índice mestre (Español)
├── README.en.md                           # Master index (English)
├── README.fr.md                           # Index (Français)
├── README.pt.md                           # Índice (Português)
├── LICENSE                                # MIT License — Lucho (@luchoxiii)
├── docs/                                  # Arquitetura, ADRs e imagens
├── rust_core/                             # Crate Rust nativo (portfolio_fast_core)
├── scripts/
│   └── run_portfolio_suite.py             # Suite automatizada multiprojeto (pytest + SAST)
└── projects/
    ├── junior/                            # ✅ 01–05
    ├── semi-senior/                       # ✅ 06–10
    ├── senior/                            # ✅ 11–15
    └── extras/                            # ✅ 16–28 (advanced, snowflake, data-science, finanzas, geoespacial, energia, mineria)
```

---

## Reprodutibilidade Docker & Podman e Critérios de conclusão

- [x] README bilíngue (`ES` + `EN`) com diagramas Mermaid, ADRs, saídas detalhadas e cenários.
- [x] Guias passo a passo de integração **Multi-Cloud (`AWS`, `Microsoft Azure`, `GCP`)** em todos os 28 projetos (`01`–`28`).
- [x] `Containerfile` OCI *rootless* (`USER appuser`, UID `10001`) compatível com Docker e Podman.
- [x] Testes unitários, de integração e segurança **OWASP Top 10 / CWE** (`874 passed`, `0 warnings`, `0 SAST`).

```bash
docker build -t <projeto>:latest -f Containerfile .
podman build -t <projeto>:latest -f Containerfile .
python scripts/run_portfolio_suite.py
```

---

## Autoria, Supervisão e Licença

- **Autor e supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii)) — Data Science / Machine Learning / Data Engineering
- **Repositório oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Portfólio:** [luchoxiii.github.io](https://luchoxiii.github.io)
- **Licença:** Publicado sob **[MIT License](LICENSE)** (`Copyright (c) 2026 Lucho (@luchoxiii)`).
