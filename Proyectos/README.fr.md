# Portfolio de Data Engineering — 28 Projets

> **Langue / Language :** [Español](readme.md) | [English](README.en.md) | **Français** | [Português](README.pt.md)

![Data Engineering](https://img.shields.io/badge/Domaine-Data%20Engineering-1565C0)
![Projets](https://img.shields.io/badge/Projets-28%2F28%20(100%25%20Actifs)-2E7D32)
![Tests](https://img.shields.io/badge/pytest-874%20passed%20%7C%200%20warnings-2E7D32)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Rust](https://img.shields.io/badge/Rust-portfolio__fast__core%20%7C%20orjson-DEA584?logo=rust&logoColor=black)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP%20%7C%20Databricks-orange)
![Containers](https://img.shields.io/badge/OCI-Docker%20%26%20Podman-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

Collection complète de **28 projets pratiques de Data Engineering**, structurés du **niveau Junior au niveau Senior** plus une section **Extras multi-niveaux et verticaux métiers (`16`–`28`)**. Chaque projet évolue d'un environnement local reproductible à coût nul vers une architecture maintenable, observable, sécurisée (**OWASP Top 10 / PCI-DSS / GDPR**), optionnellement accélérée en **Rust** et dotée d'un guide d'intégration **Multi-Cloud (`AWS`, `Microsoft Azure` et `Google Cloud Platform`)** ainsi que d'un `Containerfile` OCI *rootless* compatible **Docker & Podman**.

> **État actuel du portfolio :** **28/28 projets implémentés et vérifiés (`01`–`28` — 100 % actifs)** couverts par **874 tests automatisés (`pytest -W error` : 0 échec, 0 avertissement)** et **0 alerte SAST/compliance**.

---

## Carte générale du portfolio

```mermaid
flowchart LR
    JR["Niveau Junior (01–05)<br/>✅ 5/5 Implémentés · 125 tests<br/>ETL · GCP Lake · ADF · DW · Multi-API"]
    SSR["Niveau Semi-Senior (06–10)<br/>✅ 5/5 Implémentés · 138 tests<br/>Databricks · BigQuery · Spark · Kafka · DataOps"]
    SR["Niveau Senior (11–15)<br/>✅ 5/5 Implémentés · 143 tests<br/>Multi-Cloud · Fintech · Governance · DevSecOps · E2E"]
    EX["Extras Multi-Niveaux (16–28)<br/>✅ 13/13 Implémentés · 468 tests<br/>Avancé · Snowflake · Graphes/IA/NLP · Finances/GIS/Oil&Gas/Mines"]
    RS["rust_core/ (portfolio_fast_core)<br/>🦀 Accélération native SHA-256 · CRC32 · CWE-1236"]

    JR --> SSR --> SR --> EX
    RS -.-> JR
    RS -.-> SSR
    RS -.-> SR
    RS -.-> EX
```

---

## État maître des 28 projets

### Niveau Junior (`01`–`05`) — [Guide complet Junior (EN)](projects/junior/README.en.md) ([ES](projects/junior/README.md))

| # | Projet | Statut | Architecture principale | Clouds / Moteurs | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **01** | [01-retail-etl](projects/junior/01-retail-etl/README.en.md) | ✅ Implémenté | Batch ETL par couches + Quarantaine + UPSERT | PostgreSQL, Pandas, Rust, AWS/Azure/GCP | ✅ |
| **02** | [02-gcp-data-lake](projects/junior/02-gcp-data-lake/README.en.md) | ✅ Implémenté | Data Lake Multi-Zones (`raw`/`processed`) + ELT | GCP GCS, BigQuery, PyArrow, AWS/Azure | ✅ |
| **03** | [03-azure-data-factory](projects/junior/03-azure-data-factory/README.en.md) | ✅ Implémenté | ELT Orchestré Cloud-Native Paramétré | Azure Data Factory, ADLS Gen2, Azure SQL, AWS/GCP | ✅ |
| **04** | [04-retail-data-warehouse](projects/junior/04-retail-data-warehouse/README.en.md) | ✅ Implémenté | Kimball Star Schema + Watermark Incrémental | PostgreSQL, SQL, Power BI, AWS/Azure/GCP | ✅ |
| **05** | [05-multi-api-ingestion](projects/junior/05-multi-api-ingestion/README.en.md) | ✅ Implémenté | Hub Fan-In / Adapter + Bulkhead + Anti-SSRF | APIs REST, PostgreSQL, BigQuery, AWS/Azure/GCP | ✅ |
| | **Sous-total Junior (`01`–`05`)** | **5/5 actifs** | **Docker & Podman OCI rootless** | **OWASP Top 10 / 0 alerte** | **102 passed** |

### Niveau Semi-Senior (`06`–`10`) — [Guide complet Semi-Senior (EN)](projects/semi-senior/README.en.md) ([ES](projects/semi-senior/README.md))

| # | Projet | Statut | Architecture principale | Clouds / Moteurs | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **06** | [06-databricks-lakehouse](projects/semi-senior/06-databricks-lakehouse/README.en.md) | ✅ Implémenté | Medallion (`Bronze/Silver/Gold`) + Delta ACID + UC | Databricks (AWS/Azure/GCP), Delta Lake, DAB | **16 passed** |
| **07** | [07-bigquery-warehouse](projects/semi-senior/07-bigquery-warehouse/README.en.md) | ✅ Implémenté | Modern Data Stack ELT Dimensionnel | GCP GCS, BigQuery, dbt, Looker Studio, AWS/Azure | **19 passed** |
| **08** | [08-spark-processing](projects/semi-senior/08-spark-processing/README.en.md) | ✅ Implémenté | Traitement Distribué (AQE + Salting + Broadcast) | PySpark, Parquet, Polars/Rust, EMR/Databricks/Dataproc | **18 passed** |
| **09** | [09-kafka-gcp-streaming](projects/semi-senior/09-kafka-gcp-streaming/README.en.md) | ✅ Implémenté | Kappa Event-Driven Streaming + DLQ + Fenêtres | Kafka 3.8 KRaft, GCP Pub/Sub, Dataflow, AWS/Azure | **20 passed** |
| **10** | [10-dataops-orchestration](projects/semi-senior/10-dataops-orchestration/README.en.md) | ✅ Implémenté | DataOps & Orchestration Déclarative + CI/CD | Apache Airflow, dbt, PostgreSQL, Composer/MWAA/Azure | **52 passed** |
| | **Sous-total Semi-Senior (`06`–`10`)** | **5/5 actifs** | **Docker & Podman OCI rootless** | **Multi-Cloud + Gouvernance vérifiée** | **125 passed** |

### Niveau Senior (`11`–`15`) — [Guide complet Senior (EN)](projects/senior/README.en.md) ([ES](projects/senior/README.md))

| # | Projet | Statut | Architecture principale | Clouds / Moteurs | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **11** | [11-multicloud-lakehouse](projects/senior/11-multicloud-lakehouse/README.en.md) | ✅ Implémenté | Multi-Cloud Medallion + UniForm (Delta + Iceberg v2) | AWS S3, Azure ADLS Gen2, GCP GCS, Terraform, FinOps | **29 passed** |
| **12** | [12-fintech-realtime-platform](projects/senior/12-fintech-realtime-platform/README.en.md) | ✅ Implémenté | Kappa Stateful CEP + Delta Ledger + Replay PCI-DSS | Kafka KRaft, Flink 1.19, Delta Lake, BigQuery, Redshift | **38 passed** |
| **13** | [13-enterprise-data-governance](projects/senior/13-enterprise-data-governance/README.en.md) | ✅ Implémenté | Governance Control Plane + Policy-as-Code + GDPR | Great Expectations, Unity Catalog, Purview, Dataplex, AWS | **25 passed** |
| **14** | [14-devsecops-iac](projects/senior/14-devsecops-iac/README.en.md) | ✅ Implémenté | GitOps & Shift-Left DevSecOps Multi-Env + WORM | Terraform, Kubernetes, GitHub Actions OIDC/Trivy, AWS/Azure/GCP | **25 passed** |
| **15** | [15-enterprise-data-platform](projects/senior/15-enterprise-data-platform/README.en.md) | ✅ Implémenté | Plateforme Unifiée Batch + Streaming | Kafka KRaft, Airflow, dbt 1.11+, Parquet, Terraform, FinOps | **22 passed** |
| | **Sous-total Senior (`11`–`15`)** | **5/5 actifs** | **Docker & Podman OCI rootless** | **PCI-DSS / GDPR / RBAC / DevSecOps / Terraform** | **139 passed** |

### Extras Multi-Niveaux et Verticaux (`16`–`28`) — [Guide complet Extras (EN)](projects/extras/README.en.md) ([ES](projects/extras/README.md))

| # | Sous-dossier dans `projects/extras/` | Niveau / Domaine | Statut | Stack principale |
| :-: | :--- | :---: | :---: | :--- |
| **16** | [advanced/16-ecommerce-data-lake](projects/extras/advanced/16-ecommerce-data-lake/README.en.md) | Avancé (Cloud) | ✅ Implémenté (`34 passed`) | AWS S3, Glue, PySpark, Parquet, Athena (+ Azure/GCP) |
| **17** | [advanced/17-iot-streaming](projects/extras/advanced/17-iot-streaming/README.en.md) | Avancé (Streaming) | ✅ Implémenté (`27 passed`) | Kinesis, Lambda, S3, SNS, Parquet (+ Azure/GCP) |
| **18** | [advanced/18-financial-warehouse](projects/extras/advanced/18-financial-warehouse/README.en.md) | Avancé (DW) | ✅ Implémenté (`27 passed`) | Redshift, S3 `COPY`, Spectrum, Decimal, SOX (+ Azure/GCP) |
| **19** | [advanced/19-ml-feature-engineering](projects/extras/advanced/19-ml-feature-engineering/README.en.md) | Avancé (MLOps) | ✅ Implémenté (`28 passed`) | EMR, PySpark, Point-in-Time RFM, PSI, SageMaker (+ Azure/GCP) |
| **20** | [advanced/20-enterprise-capstone](projects/extras/advanced/20-enterprise-capstone/README.en.md) | Avancé (Capstone) | ✅ Implémenté (`35 passed`) | Batch + Streaming + Lakehouse + RBAC + Terraform (+ Azure/GCP) |
| **21** | [data-science/21-neo4j-retail-graph](projects/extras/data-science/21-neo4j-retail-graph/README.en.md) | Spécialisation (Graphes) | ✅ Implémenté (`24 passed`) | Neo4j 5, Cypher, GDS, AuraDB, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](projects/extras/data-science/22-graphrag-neo4j/README.en.md) | Spécialisation (IA/Graphes) | ✅ Implémenté (`26 passed`) | Neo4j 5 Vector Index, KG, OWASP LLM, Python, Rust |
| **23** | [snowflake/23-snowflake-elt](projects/extras/snowflake/23-snowflake-elt/README.en.md) | Semi-Senior (DW Cloud) | ✅ Implémenté (`25 passed`) | Snowflake (`COPY INTO`, Streams, Tasks, Dynamic Tables · AWS/Azure/GCP) |
| **24** | [finanzas/24-market-risk-backtesting](projects/extras/finanzas/24-market-risk-backtesting/README.en.md) | Vertical (Finances) | ✅ Implémenté (`54 passed`) | Pandas, NumPy, SciPy (VaR/CVaR/Kupiec/Bâle III), Parquet |
| **25** | [data-science/25-nlp-ticket-classification](projects/extras/data-science/25-nlp-ticket-classification/README.en.md) | Spécialisation (NLP) | ✅ Implémenté (`32 passed`) | `scikit-learn`, modèle JSON pur (`SHA-256`), PII Masking, HITL |
| **26** | [geoespacial/26-geospatial-pipeline](projects/extras/geoespacial/26-geospatial-pipeline/README.en.md) | Vertical (SIG) | ✅ Implémenté (`54 passed`) | GeoPandas, Shapely, `pyproj` (CRS métrique), GeoParquet |
| **27** | [energia/27-oil-gas-decline-curves](projects/extras/energia/27-oil-gas-decline-curves/README.en.md) | Vertical (Oil & Gas) | ✅ Implémenté (`32 passed`) | SciPy (Arps + EUR SPE-PRMS P90/P50/P10), PostgreSQL 16, Parquet |
| **28** | [mineria/28-mining-grade-model](projects/extras/mineria/28-mining-grade-model/README.en.md) | Vertical (Mines) | ✅ Implémenté (`56 passed`) | SciPy (`cKDTree`, Variogramme, LOOCV Krigeage vs IDW, JORC/NI 43-101) |
| | **Sous-total Extras (`16`–`28`)** | **13/13 actifs** | **✅ 454 passed** | **Docker & Podman OCI rootless · OWASP A01–A10 · 0 alerte** |

---

## Structure du dépôt

```text
Proyectos/
├── readme.md                              # Index maître (Español)
├── README.en.md                           # Master index (English)
├── README.fr.md                           # Index (Français)
├── README.pt.md                           # Índice (Português)
├── LICENSE                                # MIT License — Lucho (@luchoxiii)
├── docs/                                  # Architecture, ADRs et visuels
├── rust_core/                             # Crate Rust natif (portfolio_fast_core)
├── scripts/
│   └── run_portfolio_suite.py             # Suite automatisée multi-projets (pytest + SAST)
└── projects/
    ├── junior/                            # ✅ 01–05
    ├── semi-senior/                       # ✅ 06–10
    ├── senior/                            # ✅ 11–15
    └── extras/                            # ✅ 16–28 (advanced, snowflake, data-science, finanzas, geoespacial, energia, mineria)
```

---

## Reproducibilité Docker & Podman et Critères de complétion

- [x] README bilingue (`ES` + `EN`) avec diagrammes Mermaid, ADRs, sorties détaillées et scénarios.
- [x] Guides d'intégration **Multi-Cloud (`AWS`, `Microsoft Azure`, `GCP`)** pas à pas dans les 28 projets (`01`–`28`).
- [x] `Containerfile` OCI *rootless* (`USER appuser`, UID `10001`) compatible Docker et Podman.
- [x] Tests unitaires, d'intégration et sécurité **OWASP Top 10 / CWE** (`874 passed`, `0 warnings`, `0 SAST`).

```bash
docker build -t <projet>:latest -f Containerfile .
podman build -t <projet>:latest -f Containerfile .
python scripts/run_portfolio_suite.py
```

---

## Auteur, Supervision et Licence

- **Auteur et superviseur :** **Lucho** ([@luchoxiii](https://github.com/luchoxiii)) — Data Science / Machine Learning / Data Engineering
- **Dépôt officiel :** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Portfolio :** [luchoxiii.github.io](https://luchoxiii.github.io)
- **Licence :** Publié sous **[MIT License](LICENSE)** (`Copyright (c) 2026 Lucho (@luchoxiii)`).
