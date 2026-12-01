# Data Engineering Portfolio — 28 Projects

> **Language:** [Español](readme.md) | **English** | [Français](README.fr.md) | [Português](README.pt.md)

![Data Engineering](https://img.shields.io/badge/Area-Data%20Engineering-1565C0)
![Projects](https://img.shields.io/badge/Projects-28-2E7D32)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Advanced-4479A1?logo=postgresql&logoColor=white)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP-orange)

Collection of **28 hands-on Data Engineering projects**, from Junior to Senior level plus specialized domains. The goal is to build reproducible, well-documented solutions covering ingestion, batch and streaming processing, storage, dimensional modeling, orchestration, data quality, governance, security, and cloud / multi-cloud deployment.

> **Approach:** each project evolves from a working exercise into a maintainable, observable, secure, and deployable solution. Cloud services can incur costs; use free tiers, budgets, and temporary resources whenever appropriate.

---

## Table of Contents

- [Objectives](#objectives)
- [Technologies](#technologies)
- [Suggested Repository Structure](#suggested-repository-structure)
- [Junior Level (01–05)](#junior-level)
- [Semi-Senior Level (06–10)](#semi-senior-level)
- [Senior Level (11–15)](#senior-level)
- [Five Additional Advanced Projects (16–20)](#five-additional-advanced-projects)
- [Additional Projects: Snowflake, Graphs, GraphRAG & Industry Domains (21–28)](#additional-projects-snowflake-graphs-graphrag--industry-domains)
- [Architecture Standards](#architecture-standards)
- [Quality, Security & Observability](#quality-security--observability)
- [Completion Criteria](#completion-criteria)
- [Implementation Plan](#implementation-plan)
- [Official Resources](#official-resources)
- [License](#license)
- [Author](#author)

---

## Objectives

1. Design reliable ETL and ELT pipelines.
2. Integrate structured, semi-structured, and API data sources.
3. Build Data Lakes, Data Warehouses, and Lakehouse architectures.
4. Process large datasets with Spark and PySpark.
5. Implement batch and streaming data processing.
6. Orchestrate workflows, manage dependencies, and handle retries.
7. Apply automated testing, validations, and data quality controls.
8. Incorporate security, governance, lineage, and observability.
9. Automate infrastructure and deployments.
10. Document technical decisions and demonstrate reproducible results.

## Technologies

| Area | Technologies & Tools |
| :--- | :--- |
| Languages | Python, SQL, Scala, Java, Bash |
| Processing | Pandas, PyArrow, Apache Spark, PySpark, Apache Flink, Apache Beam |
| Cloud | AWS, Microsoft Azure, Google Cloud Platform (GCP) |
| Data Warehouse | BigQuery, Snowflake, Amazon Redshift, Azure SQL, PostgreSQL |
| Lakehouse | Databricks, Delta Lake, Apache Iceberg |
| Graphs & GraphRAG | Neo4j, Cypher, Graph Data Science, Vector Indexes, LLMs |
| Storage | Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage |
| Streaming | Apache Kafka, Amazon Kinesis, Google Pub/Sub, Dataflow |
| Orchestration | Apache Airflow, Azure Data Factory |
| Transformations | dbt, SQL |
| Quality & Governance | Great Expectations, Unity Catalog, Microsoft Purview, Dataplex |
| DevOps | Docker, Podman, Kubernetes, GitHub Actions, Terraform |
| Visualization | Power BI, Tableau, Looker Studio |
| Formats | CSV, JSON, Avro, Parquet, GeoParquet |

Not every tool is required in every project. Choose the technology that best solves the problem and justify the decision.

## Suggested Repository Structure

```text
data-engineering-portfolio/
├── README.md
├── docs/
│   ├── architecture/
│   ├── decisions/
│   └── images/
├── projects/
│   ├── junior/
│   │   ├── 01-retail-etl/
│   │   ├── 02-gcp-data-lake/
│   │   ├── 03-azure-data-factory/
│   │   ├── 04-retail-data-warehouse/
│   │   └── 05-multi-api-ingestion/
│   ├── semi-senior/
│   │   ├── 06-databricks-lakehouse/
│   │   ├── 07-bigquery-warehouse/
│   │   ├── 08-spark-processing/
│   │   ├── 09-kafka-gcp-streaming/
│   │   ├── 10-dataops-orchestration/
│   │   └── 23-snowflake-elt/
│   ├── senior/
│   │   ├── 11-multi-cloud-lakehouse/
│   │   ├── 12-fintech-streaming/
│   │   ├── 13-data-governance-quality/
│   │   ├── 14-devsecops-iac/
│   │   └── 15-enterprise-data-platform/
│   ├── data-science/
│   │   ├── 21-neo4j-retail-graph/
│   │   ├── 22-graphrag-neo4j/
│   │   └── 25-nlp-ticket-classification/
│   ├── finanzas/24-market-risk-backtesting/
│   ├── geoespacial/26-geospatial-pipeline/
│   ├── energia/27-oil-gas-decline-curves/
│   ├── mineria/28-mining-grade-model/
│   └── advanced/
│       ├── 16-ecommerce-data-lake/
│       ├── 17-iot-streaming/
│       ├── 18-financial-warehouse/
│       ├── 19-ml-feature-engineering/
│       └── 20-enterprise-capstone/
├── scripts/
├── infrastructure/
├── tests/
└── .github/workflows/
```

Each project must be self-contained with its own `README.md`, configuration, source code, tests, and architecture diagram.

---

# Junior Level

## 01. Retail Sales ETL Pipeline
- **Objective:** Build an idempotent ETL pipeline that reads sales from CSV files, cleans/validates records, quarantines invalid rows, and loads clean data into PostgreSQL.
- **Technologies:** Python, Pandas, PostgreSQL, SQL, Docker / Podman.
- **Architecture:** `CSV → Python Extraction → Cleaning & Validation → PostgreSQL → Analytical SQL`
- **Acceptance Criteria:** Runs from scratch, validates data, logs errors, quarantines bad records, and can be re-run without creating duplicates.

## 02. Basic Data Lake on GCP
- **Objective:** Build a Data Lake on Google Cloud with `raw` and `processed` zones, converting CSV/JSON to Hive-partitioned Parquet with PyArrow and exposing data in BigQuery.
- **Technologies:** Google Cloud Storage, BigQuery, Python, PyArrow.
- **Architecture:** `CSV / JSON → Python → Cloud Storage (raw) → PyArrow Transform → Cloud Storage (processed Parquet) → BigQuery`
- **Acceptance Criteria:** Files are stored cleanly by zone/partition, processed data is queryable in BigQuery, and the workflow is reproducible.

## 03. Azure Data Factory Integration
- **Objective:** Integrate multi-source data using parameterized Azure Data Factory (ADF) pipelines, ADLS Gen2, and Azure SQL Database with Managed Identity and Key Vault.
- **Technologies:** Azure Data Factory, ADLS Gen2, Azure SQL Database, Python.
- **Architecture:** `CSV / SQL Source → Azure Data Factory → ADLS Gen2 → Transformation → Azure SQL`
- **Acceptance Criteria:** Moves data end-to-end with validation, audit logging of succeeded/failed runs, and parameterized paths/dates.

## 04. Retail Data Warehouse
- **Objective:** Design a dimensional star-schema Data Warehouse to analyze sales, products, customers, and stores with incremental loads and BI analytics.
- **Technologies:** PostgreSQL / SQL Server, SQL, Python, Power BI.
- **Architecture:** `Operational Sources → Python/SQL ETL → Star Schema Data Warehouse → Power BI`
- **Acceptance Criteria:** Answers analytical queries accurately (revenue, average ticket, time trends) while preserving referential integrity.

## 05. Multi-API Ingestion
- **Objective:** Consume at least three REST APIs with pagination, timeouts, retries, rate-limit handling, JSON normalization, and unified persistence.
- **Technologies:** Python, REST APIs, PostgreSQL, BigQuery.
- **Acceptance Criteria:** Integrates all sources without blocking the entire pipeline if one API fails.

---

# Semi-Senior Level

## 06. Lakehouse with Databricks & Delta Lake
- **Objective:** Implement a Medallion architecture (Bronze, Silver, Gold) with ACID transactions, optimization, and Unity Catalog governance.
- **Technologies:** Azure Databricks, PySpark, Delta Lake, Unity Catalog, ADLS Gen2.

## 07. Advanced Data Warehouse in BigQuery
- **Objective:** Build a scalable analytical warehouse using BigQuery, dbt models, automated tests, partitioning/clustering, and Looker Studio.
- **Technologies:** GCP, BigQuery, dbt, Cloud Storage, Looker Studio.

## 08. Distributed Processing with Spark
- **Objective:** Process large volumes with Apache Spark/PySpark, evaluate partitioning and skew, inspect execution plans, and benchmark optimizations.
- **Technologies:** Apache Spark, PySpark, Parquet, AWS EMR or Databricks.

## 09. Streaming with Kafka & GCP
- **Objective:** Build a real-time event pipeline with producers, schema validation, dead-letter/retry handling, Dataflow processing, and BigQuery storage.
- **Technologies:** Apache Kafka, Google Pub/Sub, Dataflow, BigQuery.

## 10. DataOps & Orchestration
- **Objective:** Automate data pipelines with Apache Airflow DAGs, dbt transformations, Docker, automated tests, and GitHub Actions CI/CD.
- **Technologies:** Apache Airflow, Docker, dbt, PostgreSQL, GitHub Actions.

---

# Senior Level

## 11. Multi-Cloud Enterprise Lakehouse
- **Objective:** Design a portable Lakehouse integrating AWS S3, ADLS Gen2, and GCS with Delta Lake / Apache Iceberg and Terraform IaC.
- **Technologies:** Databricks, AWS, Azure, GCP, Delta Lake, Apache Iceberg, Terraform.

## 12. Real-Time Fintech Platform
- **Objective:** Process financial transactions in real time with Kafka and Flink, stateful anomaly detection, idempotency, and audit history (synthetic data only).
- **Technologies:** Apache Kafka, Apache Flink, Databricks, Delta Lake, BigQuery or Redshift.

## 13. Enterprise Data Governance & Quality
- **Objective:** Implement data cataloging, business glossary, sensitivity classification, Great Expectations quality rules, lineage, and RBAC policies.
- **Technologies:** Unity Catalog, Microsoft Purview, Dataplex, dbt, Great Expectations.

## 14. DevSecOps & Infrastructure as Code
- **Objective:** Automate secure multi-environment (`dev`, `staging`, `prod`) deployments using Terraform modules, static security analysis, secret management, and approval gates.
- **Technologies:** Terraform, Kubernetes, Docker, GitHub Actions, AWS/Azure/GCP.

## 15. End-to-End Enterprise Data Platform
- **Objective:** Integrate batch + streaming ingestion, Medallion Lakehouse, orchestration, data quality, governance, observability, and IaC into one platform.
- **Technologies:** AWS/Azure/GCP, Spark, Airflow, dbt, Kafka, Docker, Terraform, BI tools.

---

# Five Additional Advanced Projects

## 16. E-Commerce Data Lake
- **Objective:** Process ~1M e-commerce records from S3 Raw to partitioned compressed Parquet via AWS Glue/PySpark and benchmark Athena queries vs CSV.
- **Technologies:** AWS S3, AWS Glue, PySpark, Parquet, Amazon Athena.

## 17. IoT Streaming Pipeline
- **Objective:** Simulate 100 sensors streaming to Amazon Kinesis, detect anomalies in AWS Lambda, archive history in S3, and trigger SNS alerts.
- **Technologies:** Amazon Kinesis, AWS Lambda, Amazon S3, Amazon SNS.

## 18. Financial Data Warehouse
- **Objective:** Build a dimensional financial warehouse on Amazon Redshift with S3 `COPY`, Redshift Spectrum external queries, and sort/dist key tuning.
- **Technologies:** Amazon Redshift, Amazon S3, Redshift Spectrum, SQL, BI.

## 19. Feature Engineering for Machine Learning
- **Objective:** Build a distributed PySpark pipeline generating RFM and temporal features without leakage and publishing to SageMaker Feature Store.
- **Technologies:** AWS EMR, Apache Spark, PySpark, SageMaker Feature Store.

## 20. Capstone: Enterprise Data Platform
- **Objective:** Combine batch, streaming, Data Warehouse, IaC, CI/CD, security, and monitoring in an end-to-end enterprise platform (~40h initial scoped build).
- **Technologies:** AWS/Azure/GCP, Spark, Kafka, Airflow, dbt, Terraform, Docker, BI.

---

# Additional Projects: Snowflake, Graphs, GraphRAG & Industry Domains

These eight projects are **already implemented** in the repository with code, tests, and dedicated READMEs.

## 21. Retail Purchase Graph in Neo4j
- **Objective:** Model purchases as a graph, recommend products via Jaccard similarity, and detect communities with Louvain.
- **Technologies:** Neo4j 5, Cypher, Graph Data Science, Python, pandas.
- **Code:** [`data-science/21-neo4j-retail-graph`](data-science/21-neo4j-retail-graph)

## 22. GraphRAG with Neo4j
- **Objective:** Answer multi-hop questions combining vector search with an LLM-extracted knowledge graph, with citations and *vector-only* vs *GraphRAG* evaluation.
- **Technologies:** Neo4j (vector index), Python, LLM (Anthropic), sentence-transformers.
- **Code:** [`data-science/22-graphrag-neo4j`](data-science/22-graphrag-neo4j)

## 23. ELT in Snowflake
- **Objective:** Snowflake ELT pipeline using `COPY INTO`, incremental Streams & Tasks, quarantine, Dynamic Tables marts, and credit control via Resource Monitors.
- **Technologies:** Snowflake, SQL, Python (`snowflake-connector-python`).
- **Code:** [`semi-senior/23-snowflake-elt`](semi-senior/23-snowflake-elt)

## 24. Market Risk & Backtesting
- **Objective:** Validate price quality, compute VaR/CVaR/drawdown, and test a look-ahead-free strategy with Kupiec VaR backtesting.
- **Technologies:** Python, pandas, NumPy, SciPy, Parquet.
- **Code:** [`finanzas/24-market-risk-backtesting`](finanzas/24-market-risk-backtesting)

## 25. NLP: Support Ticket Classification
- **Objective:** Classify Spanish support tickets, mask PII, and route low-confidence tickets to manual review without train/test leakage.
- **Technologies:** Python, scikit-learn (TF-IDF + Logistic Regression), joblib.
- **Code:** [`data-science/25-nlp-ticket-classification`](data-science/25-nlp-ticket-classification)

## 26. Geospatial Pipeline
- **Objective:** Validate and reproject spatial layers, perform spatial joins, and measure emergency service coverage per zone in metric CRS.
- **Technologies:** GeoPandas, Shapely, pyproj, GeoParquet.
- **Code:** [`geoespacial/26-geospatial-pipeline`](geoespacial/26-geospatial-pipeline)

## 27. Oil & Gas: Decline Curves
- **Objective:** Fit Arps decline curves per well, estimate EUR with P90/P50/P10 uncertainty, and alert underperforming wells.
- **Technologies:** Python, SciPy (robust least squares), pandas.
- **Code:** [`energia/27-oil-gas-decline-curves`](energia/27-oil-gas-decline-curves)

## 28. Mining: Ore Grade Modeling
- **Objective:** Drillhole QA/QC, variogram modeling, Ordinary Kriging vs IDW, and grade-tonnage curve validated against known ground truth.
- **Technologies:** Python, SciPy (`cKDTree`, `curve_fit`), pandas.
- **Code:** [`mineria/28-mining-grade-model`](mineria/28-mining-grade-model)

---

## Architecture Standards

- **Separation of concerns:** independent modules for extraction, transformation, loading, and consumption.
- **Idempotency:** re-running a pipeline must not create duplicates or inconsistent state.
- **Reprocessing:** ability to replay data by date, partition, or batch.
- **Scalability & Portability:** identify capacity limits and avoid unnecessary vendor lock-in.
- **Externalized configuration & Data contracts:** separate code from parameters/secrets and document schemas explicitly.

## Quality, Security & Observability

- **Data Quality:** completeness, uniqueness, type/range checks, referential integrity, freshness, and quarantine of invalid records.
- **Security (OWASP):** zero hardcoded secrets, environment variables / secret managers, least privilege & RBAC, encryption in transit & at rest, PII masking, non-root containers, and audit logs.
- **Observability:** run IDs, timestamps, rows read/valid/quarantined/loaded, duration, status, retries, and SLA/SLO alerts.

## Completion Criteria

- [ ] Dedicated `README.md` with objective, scope, and prerequisites
- [ ] Architecture and data-flow diagram
- [ ] Installation, configuration, and deployment instructions
- [ ] Clean, versioned source code and sample datasets
- [ ] Unit, integration, and security tests
- [ ] Data quality validations, error handling, logs, and retries
- [ ] Secure configuration with zero exposed secrets
- [ ] Sample analytical queries, limitations, improvements, and cloud cost estimates

## Implementation Plan

| Stage | Projects | Expected Outcome |
| :--- | :--- | :--- |
| Foundations | 01–05 | ETL, SQL, APIs, storage, and dimensional modeling |
| Processing & Cloud | 06–10 | Lakehouse, BigQuery, Spark, streaming, and DataOps |
| Enterprise Architecture | 11–15 | Multi-cloud, fintech, governance, DevSecOps, and full platform |
| Specialization | 16–20 | E-commerce, IoT, finance, ML features, and capstone |
| Graphs, Snowflake & Domains | 21–28 | Neo4j, GraphRAG, Snowflake, finance, NLP, GIS, Oil & Gas, and mining |

## Official Resources

[Python](https://docs.python.org/3/) · [PostgreSQL](https://www.postgresql.org/docs/) · [Apache Spark](https://spark.apache.org/docs/latest/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Apache Kafka](https://kafka.apache.org/documentation/) · [Databricks](https://docs.databricks.com/) · [Delta Lake](https://docs.delta.io/) · [BigQuery](https://cloud.google.com/bigquery/docs) · [Cloud Storage](https://cloud.google.com/storage/docs) · [Azure Data Factory](https://learn.microsoft.com/azure/data-factory/) · [ADLS Gen2](https://learn.microsoft.com/azure/storage/blobs/data-lake-storage-introduction) · [AWS Glue](https://docs.aws.amazon.com/glue/) · [Amazon S3](https://docs.aws.amazon.com/s3/) · [Amazon Redshift](https://docs.aws.amazon.com/redshift/) · [Terraform](https://developer.hashicorp.com/terraform/docs) · [dbt](https://docs.getdbt.com/) · [Great Expectations](https://docs.greatexpectations.io/)

## License

This repository can be published under the **MIT** license. Before adding it, create a `LICENSE` file and verify that all external datasets and examples allow that license.

---

## Author

**Luciano — Data Science / Machine Learning / Data Engineering**

- GitHub: [@luchoxiii](https://github.com/luchoxiii)
- Portfolio: [luchoxiii.github.io](https://luchoxiii.github.io)

> This portfolio is intended for educational and technical demonstration purposes. Diagrams represent reference architectures and should be adapted to the requirements, limits, costs, and security policies of your target environment.
