# Portafolio de Data Engineering — 28 Proyectos

> **Idioma / Language:** **Español** | [English](README.en.md) | [Français](README.fr.md) | [Português](README.pt.md)

![Data Engineering](https://img.shields.io/badge/Area-Data%20Engineering-1565C0)
![Proyectos](https://img.shields.io/badge/Proyectos-28%2F28%20(100%25%20Activos)-2E7D32)
![Tests](https://img.shields.io/badge/pytest-874%20passed%20%7C%200%20warnings-2E7D32)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![Rust](https://img.shields.io/badge/Rust-portfolio__fast__core%20%7C%20orjson-DEA584?logo=rust&logoColor=black)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP%20%7C%20Databricks-orange)
![Containers](https://img.shields.io/badge/OCI-Docker%20%26%20Podman-2496ED?logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-blue)

Colección integral de **28 proyectos prácticos de Data Engineering**, estructurados desde **Nivel Junior hasta Senior** más una carpeta **Extras multi-nivel y verticales de industria (`16`–`28`)**. Cada proyecto evoluciona desde un caso reproducible local sin costo hacia una arquitectura mantenible, observable, segura (**OWASP Top 10 / PCI-DSS / GDPR**), acelerada opcionalmente en **Rust** y lista para desplegar en **AWS, Azure, GCP y Databricks** mediante **Docker / Podman** y **Terraform**.

> **Estado actual del portafolio:** **28/28 proyectos implementados y verificados (`01`–`28` — 100% activos)** con **874 pruebas automatizadas (`pytest -W error`: 0 fallos, 0 advertencias)** y **0 hallazgos SAST/compliance**.

---

## Tabla de contenidos

- [Mapa general del portafolio](#mapa-general-del-portafolio)
- [Estado maestro de los 28 proyectos](#estado-maestro-de-los-28-proyectos)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Tecnologías y aceleración Rust](#tecnologías-y-aceleración-rust)
- [Guías detalladas por nivel](#guías-detalladas-por-nivel)
- [Reproducibilidad en Docker y Podman](#reproducibilidad-en-docker-y-podman)
- [Estándares de arquitectura, calidad, seguridad y observabilidad](#estándares-de-arquitectura-calidad-seguridad-y-observabilidad)
- [Criterios de finalización](#criterios-de-finalización)
- [Recursos oficiales](#recursos-oficiales)
- [Autoría, Supervisión y Licencia](#autoría-supervisión-y-licencia)

---

## Mapa general del portafolio

```mermaid
flowchart LR
    JR["Nivel Junior (01–05)<br/>✅ 5/5 Implementados · 125 tests<br/>ETL · GCP Lake · ADF · DW · Multi-API"]
    SSR["Nivel Semi-Senior (06–10)<br/>✅ 5/5 Implementados · 138 tests<br/>Databricks · BigQuery · Spark · Kafka · DataOps"]
    SR["Nivel Senior (11–15)<br/>✅ 5/5 Implementados · 143 tests<br/>Multi-Cloud · Fintech · Governance · DevSecOps · E2E"]
    EX["Extras Multi-Nivel (16–28)<br/>✅ 13/13 Implementados · 468 tests<br/>Avanzado · Snowflake · Grafos/IA/NLP · Finanzas/GIS/Oil&Gas/Minería"]
    RS["rust_core/ (portfolio_fast_core)<br/>🦀 Aceleración nativa SHA-256 · CRC32 · CWE-1236"]

    JR --> SSR --> SR --> EX
    RS -.-> JR
    RS -.-> SSR
    RS -.-> SR
    RS -.-> EX
```

---

## Estado maestro de los 28 proyectos

### Nivel Junior (`01`–`05`) — [Ver guía completa Junior](projects/junior/README.md) ([EN](projects/junior/README.en.md))

| # | Proyecto | Estado | Arquitectura principal | Nubes / Motores | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **01** | [01-retail-etl](projects/junior/01-retail-etl/README.md) | ✅ Implementado | Batch ETL por capas + Quarantine + UPSERT | PostgreSQL, Pandas, Rust | ✅ |
| **02** | [02-gcp-data-lake](projects/junior/02-gcp-data-lake/README.md) | ✅ Implementado | Data Lake Multi-Zona (`raw`/`processed`) + ELT | GCP GCS, BigQuery, PyArrow | ✅ |
| **03** | [03-azure-data-factory](projects/junior/03-azure-data-factory/README.md) | ✅ Implementado | ELT Orquestado Cloud-Native Parametrizado | Azure Data Factory, ADLS Gen2, Azure SQL | ✅ |
| **04** | [04-retail-data-warehouse](projects/junior/04-retail-data-warehouse/README.md) | ✅ Implementado | Kimball Star Schema + Watermark Incremental | PostgreSQL, SQL, Power BI | ✅ |
| **05** | [05-multi-api-ingestion](projects/junior/05-multi-api-ingestion/README.md) | ✅ Implementado | Hub Fan-In / Adapter + Bulkhead + Anti-SSRF | REST APIs, PostgreSQL, BigQuery | ✅ |
| | **Subtotal Junior (`01`–`05`)** | **5/5 activos** | **Docker & Podman OCI rootless** | **OWASP Top 10 / 0 hallazgos** | **125 passed** |

### Nivel Semi-Senior (`06`–`10`) — [Ver guía completa Semi-Senior](projects/semi-senior/README.md) ([EN](projects/semi-senior/README.en.md))

| # | Proyecto | Estado | Arquitectura principal | Nubes / Motores | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **06** | [06-databricks-lakehouse](projects/semi-senior/06-databricks-lakehouse/README.md) | ✅ Implementado | Medallion (`Bronze/Silver/Gold`) + Delta ACID + UC | Azure/AWS/GCP Databricks, Delta Lake, DAB | **19 passed** |
| **07** | [07-bigquery-warehouse](projects/semi-senior/07-bigquery-warehouse/README.md) | ✅ Implementado | Modern Data Stack ELT Dimensional | GCP GCS, BigQuery, dbt, Looker Studio | **21 passed** |
| **08** | [08-spark-processing](projects/semi-senior/08-spark-processing/README.md) | ✅ Implementado | Procesamiento Distribuido (AQE + Salting + Broadcast) | PySpark, Parquet, Polars/Rust, EMR/Databricks/Dataproc | **21 passed** |
| **09** | [09-kafka-gcp-streaming](projects/semi-senior/09-kafka-gcp-streaming/README.md) | ✅ Implementado | Kappa Event-Driven Streaming + DLQ + Ventanas | Kafka 3.8 KRaft, GCP Pub/Sub, Dataflow/Beam, BigQuery | **22 passed** |
| **10** | [10-dataops-orchestration](projects/semi-senior/10-dataops-orchestration/README.md) | ✅ Implementado | DataOps & Orquestación Declarativa + CI/CD | Apache Airflow, dbt, PostgreSQL, Composer/MWAA, Actions | **55 passed** |
| | **Subtotal Semi-Senior (`06`–`10`)** | **5/5 activos** | **Docker & Podman OCI rootless** | **Multi-Cloud + Gobernanza verificada** | **138 passed** |

### Nivel Senior (`11`–`15`) — [Ver guía completa Senior](projects/senior/README.md) ([EN](projects/senior/README.en.md))

| # | Proyecto | Estado | Arquitectura principal | Nubes / Motores | Tests |
| :-: | :--- | :---: | :--- | :--- | :---: |
| **11** | [11-multicloud-lakehouse](projects/senior/11-multicloud-lakehouse/README.md) | ✅ Implementado | Multi-Cloud Medallion + UniForm (Delta + Iceberg v2) | AWS S3, Azure ADLS Gen2, GCP GCS, Terraform, FinOps | **30 passed** |
| **12** | [12-fintech-realtime-platform](projects/senior/12-fintech-realtime-platform/README.md) | ✅ Implementado | Kappa Stateful CEP + Delta Ledger + Replay PCI-DSS | Kafka KRaft, Flink 1.19, Delta Lake, BigQuery, Redshift | **39 passed** |
| **13** | [13-enterprise-data-governance](projects/senior/13-enterprise-data-governance/README.md) | ✅ Implementado | Governance Control Plane + Policy-as-Code + GDPR | Great Expectations, Unity Catalog, Purview, Dataplex, dbt | **26 passed** |
| **14** | [14-devsecops-iac](projects/senior/14-devsecops-iac/README.md) | ✅ Implementado | GitOps & Shift-Left DevSecOps Multi-Ambiente + WORM | Terraform, Kubernetes, GitHub Actions OIDC/Trivy, AWS/Azure/GCP | **25 passed** |
| **15** | [15-enterprise-data-platform](projects/senior/15-enterprise-data-platform/README.md) | ✅ Implementado | Plataforma Empresarial Unificada Batch + Streaming | Kafka KRaft, Airflow, dbt 1.11+, PyArrow Parquet, Terraform, FinOps | **23 passed** |
| | **Subtotal Senior (`11`–`15`)** | **5/5 activos** | **Docker & Podman OCI rootless** | **PCI-DSS / GDPR / RBAC / DevSecOps / Terraform** | **143 passed** |

### Extras Multi-Nivel y Verticales (`16`–`28`) — [Ver guía completa Extras](projects/extras/README.md) ([EN](projects/extras/README.en.md))

Los proyectos `16`–`28` se organizan dentro de **`projects/extras/`** agrupados por nivel y vertical de industria:

| # | Subcarpeta en `projects/extras/` | Nivel / Dominio | Estado | Stack principal |
| :-: | :--- | :---: | :---: | :--- |
| **16** | [advanced/16-ecommerce-data-lake](projects/extras/advanced/16-ecommerce-data-lake/README.md) | Avanzado (Cloud) | ✅ Implementado (`35 passed`) | AWS S3, Glue, PySpark, PyArrow/Parquet, Athena |
| **17** | [advanced/17-iot-streaming](projects/extras/advanced/17-iot-streaming/README.md) | Avanzado (Streaming) | ✅ Implementado (`28 passed`) | Amazon Kinesis, AWS Lambda, S3, SNS, Parquet |
| **18** | [advanced/18-financial-warehouse](projects/extras/advanced/18-financial-warehouse/README.md) | Avanzado (DW) | ✅ Implementado (`28 passed`) | Amazon Redshift, S3 `COPY`, Spectrum, Decimal, SQL |
| **19** | [advanced/19-ml-feature-engineering](projects/extras/advanced/19-ml-feature-engineering/README.md) | Avanzado (MLOps) | ✅ Implementado (`29 passed`) | AWS EMR, PySpark, SageMaker Feature Store, Parquet |
| **20** | [advanced/20-enterprise-capstone](projects/extras/advanced/20-enterprise-capstone/README.md) | Avanzado (Capstone) | ✅ Implementado (`36 passed`) | Batch + Streaming + Lakehouse + RBAC + IaC + CI/CD |
| **21** | [data-science/21-neo4j-retail-graph](projects/extras/data-science/21-neo4j-retail-graph/README.md) | Especialización (Grafos) | ✅ Implementado (`25 passed`) | Neo4j 5, Cypher, Graph Data Science, Python, Rust |
| **22** | [data-science/22-graphrag-neo4j](projects/extras/data-science/22-graphrag-neo4j/README.md) | Especialización (IA/Grafos) | ✅ Implementado (`27 passed`) | Neo4j 5 Vector Index, Cypher, Python, JSON Schema, Rust |
| **23** | [snowflake/23-snowflake-elt](projects/extras/snowflake/23-snowflake-elt/README.md) | Semi-Senior (DW Cloud) | ✅ Implementado (`26 passed`) | Snowflake (`COPY INTO`, Streams, Tasks, Dynamic Tables) |
| **24** | [finanzas/24-market-risk-backtesting](projects/extras/finanzas/24-market-risk-backtesting/README.md) | Vertical (Finanzas) | ✅ Implementado (`55 passed`) | Python, Pandas, NumPy, SciPy (VaR/CVaR/Kupiec), Parquet |
| **25** | [data-science/25-nlp-ticket-classification](projects/extras/data-science/25-nlp-ticket-classification/README.md) | Especialización (NLP) | ✅ Implementado (`33 passed`) | Python, `scikit-learn`, `SafeJSON` (`SHA-256`), PII Masking, Rust |
| **26** | [geoespacial/26-geospatial-pipeline](projects/extras/geoespacial/26-geospatial-pipeline/README.md) | Vertical (GIS) | ✅ Implementado (`56 passed`) | GeoPandas, Shapely, `pyproj`, GeoParquet |
| **27** | [energia/27-oil-gas-decline-curves](projects/extras/energia/27-oil-gas-decline-curves/README.md) | Vertical (Oil & Gas) | ✅ Implementado (`33 passed`) | Python, SciPy (Arps + EUR P90/P50/P10), Parquet, Rust |
| **28** | [mineria/28-mining-grade-model](projects/extras/mineria/28-mining-grade-model/README.md) | Vertical (Minería) | ✅ Implementado (`57 passed`) | Python, SciPy (`cKDTree`, Variograma, Kriging vs IDW) |
| | **Subtotal Extras (`16`–`28`)** | **13/13 activos** | **✅ 468 passed** | **Docker & Podman OCI rootless · OWASP A01–A10 · 0 hallazgos SAST/compliance** |

---

## Estructura del repositorio

```text
Proyectos/
├── readme.md                              # Índice maestro (Español)
├── README.en.md                           # Master index (English)
├── README.fr.md                           # Index (Français)
├── README.pt.md                           # Índice (Português)
├── LICENSE                                # MIT License — Lucho (@luchoxiii)
├── docs/
│   ├── architecture/                      # Diagramas globales y mapas multi-cloud
│   ├── decisions/                         # Architecture Decision Records (ADRs)
│   └── images/                            # Capturas de dashboards, UI y benchmarks
├── rust_core/                             # Crate Rust nativo (portfolio_fast_core)
├── scripts/
│   └── run_portfolio_suite.py             # Suite automatizada multi-proyecto (pytest + SAST)
└── projects/
    ├── junior/                            # ✅ 01–05 (README.md, README.en.md, LICENSE)
    │   ├── 01-retail-etl/
    │   ├── 02-gcp-data-lake/
    │   ├── 03-azure-data-factory/
    │   ├── 04-retail-data-warehouse/
    │   └── 05-multi-api-ingestion/
    ├── semi-senior/                       # ✅ 06–10 (README.md, README.en.md, LICENSE)
    │   ├── 06-databricks-lakehouse/
    │   ├── 07-bigquery-warehouse/
    │   ├── 08-spark-processing/
    │   ├── 09-kafka-gcp-streaming/
    │   └── 10-dataops-orchestration/
    ├── senior/                            # ✅ 11–15 (README.md, README.en.md, LICENSE)
    │   ├── 11-multicloud-lakehouse/
    │   ├── 12-fintech-realtime-platform/
    │   ├── 13-enterprise-data-governance/
    │   ├── 14-devsecops-iac/
    │   └── 15-enterprise-data-platform/
    └── extras/                            # ✅ 16–28 multi-nivel y verticales (README.md, README.en.md, LICENSE)
        ├── advanced/                      # ✅ 16–20 (Avanzado Cloud & Capstone)
        ├── snowflake/                     # ✅ 23 (Snowflake ELT)
        ├── data-science/                  # ✅ 21, 22, 25 (Grafos, GraphRAG, NLP)
        ├── finanzas/                      # ✅ 24 (Market Risk & Backtesting)
        ├── geoespacial/                   # ✅ 26 (GIS & GeoParquet)
        ├── energia/                       # ✅ 27 (Oil & Gas)
        └── mineria/                       # ✅ 28 (Minería / Geoestadística)
```

---

## Tecnologías y aceleración Rust

| Área | Tecnologías y herramientas |
| :--- | :--- |
| **Lenguajes** | Python 3.11+, SQL, Rust (FFI nativo), PowerShell, Bash |
| **Aceleración nativa Rust** | [`rust_core` (`portfolio_fast_core`)](rust_core/README.md) para SHA-256 PII, CRC32/Salting y CWE-1236 paralelo + `orjson` + `Polars` (con fallback portátil a Python puro) |
| **Procesamiento** | Pandas, PyArrow, Polars, Apache Spark, PySpark, Apache Flink, Apache Beam |
| **Cloud** | AWS, Microsoft Azure, Google Cloud Platform (GCP), Databricks |
| **Data Warehouse** | BigQuery, Snowflake, Amazon Redshift, Azure SQL, PostgreSQL |
| **Lakehouse & Formatos** | Delta Lake, Apache Iceberg v2 (UniForm), Parquet (Snappy/ZSTD), GeoParquet, JSON/JSONL, CSV |
| **Almacenamiento** | Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage |
| **Streaming** | Apache Kafka 3.8 KRaft, Amazon Kinesis, Google Pub/Sub, Dataflow, Flink CEP |
| **Orquestación & DataOps** | Apache Airflow 2.10, Cloud Composer, AWS MWAA, Azure Data Factory, dbt |
| **Calidad y Gobierno** | Great Expectations, Unity Catalog, Microsoft Purview, GCP Dataplex, RBAC/ABAC, GDPR, PCI-DSS |
| **Contenedores & IaC** | Docker, Podman (`Containerfile` OCI rootless), Compose, Kubernetes, Terraform, GitHub Actions |
| **Grafos, IA & BI** | Neo4j 5, GraphRAG, scikit-learn, SciPy, GeoPandas, Power BI, Looker Studio |

---

## Guías detalladas por nivel

Cada nivel dispone de su propia documentación completa (en español e inglés) con diagramas Mermaid, justificación arquitectónica, matriz multi-cloud, comandos Docker/Podman y resultados de pruebas:

- **Nivel Junior (`01`–`05`):** [projects/junior/README.md](projects/junior/README.md) | [English](projects/junior/README.en.md)
- **Nivel Semi-Senior (`06`–`10`):** [projects/semi-senior/README.md](projects/semi-senior/README.md) | [English](projects/semi-senior/README.en.md)
- **Nivel Senior (`11`–`15`):** [projects/senior/README.md](projects/senior/README.md) | [English](projects/senior/README.en.md)
- **Extras Multi-Nivel y Verticales (`16`–`28`):** [projects/extras/README.md](projects/extras/README.md) | [English](projects/extras/README.en.md)
- **Núcleo nativo Rust compartido:** [rust_core/README.md](rust_core/README.md)

---

## Reproducibilidad en Docker y Podman

Todos los **28 proyectos implementados (`01`–`28`)** incluyen un **`Containerfile` estándar OCI** basado en imágenes totalmente calificadas (`docker.io/...`), ejecutable sin cambios tanto en **Docker** como en **Podman** bajo un usuario **no-root (`appuser`, UID `10001`)**.

```bash
# Construir cualquier proyecto (idéntico en Docker y Podman)
docker build -t <proyecto>:latest -f Containerfile .
podman build -t <proyecto>:latest -f Containerfile .

# Ejecutar suite global automatizada (tests + SAST) sobre los 28 proyectos activos
python scripts/run_portfolio_suite.py
```

---

## Estándares de arquitectura, calidad, seguridad y observabilidad

### Principios arquitectónicos
- **Separación de responsabilidades:** extracción, validación/cuarentena, transformación, carga y consumo en módulos independientes.
- **Idempotencia estricta y reprocesamiento:** re-ejecutar lotes o backfills nunca genera duplicados (`UPSERT`, `MERGE`, `delete+insert`, `row_ids` o Delta replay).
- **Portabilidad multi-cloud:** formatos abiertos (Parquet, Delta Lake, Iceberg v2) y configuración externa sin acoplamiento innecesario.
- **Contratos de datos:** validación de esquemas, tipos, encabezados duplicados y evolución controlada.

### Calidad, Seguridad (OWASP Top 10 / PCI-DSS / GDPR) y Observabilidad
- **Calidad de datos:** completitud, unicidad, validez de dominios/rangos, frescura SLA, reconciliación financiera y cuarentena/DLQ trazable.
- **Seguridad verificada:** cero secretos hardcodeados (solo `.env` ignorado / Secret Managers / ADC / Managed Identity / OIDC), RBAC *Deny-by-Default*, enmascaramiento/hashing SHA-256 de PII, bloqueo Luhn anti-PAN, protección anti-Path Traversal (`CWE-22`), anti-SQLi (`CWE-89`), anti-Command Injection (`CWE-78`), anti-CSV Formula Injection (`CWE-1236`), anti-DoS (`CWE-400`/`CWE-674`) y anti-SSRF (`OWASP A10`).
- **Observabilidad:** logs estructurados, auditoría por ejecución y tarea, percentiles de latencia (`p50`/`p95`/`p99`), throughput y alertas SLA/calidad.

---

## Criterios de finalización

Un proyecto se considera completo cuando cumple al 100%:

- [x] README bilingüe (`ES` + `EN`) con objetivo, arquitectura y justificación técnica.
- [x] Diagrama de arquitectura y flujo de datos.
- [x] Código modular, tipado y versionado con datos sintéticos reproducibles.
- [x] `Containerfile` OCI rootless compatible con Docker y Podman.
- [x] Pruebas unitarias, de integración y seguridad OWASP (`pytest -W error`).
- [x] Validaciones de calidad, cuarentena/DLQ e idempotencia verificada.
- [x] Configuración segura sin secretos expuestos y estimación de costos/gobernanza cloud.
- [x] Guía paso a paso de integración **Multi-Cloud (`AWS`, `Microsoft Azure` y `Google Cloud Platform`)** con matriz de equivalencias en `README.md` y `README.en.md` de los 28 proyectos (`01`–`28`).

---

## Recursos oficiales

- [Python](https://docs.python.org/3/) · [Rust](https://doc.rust-lang.org/) · [PostgreSQL](https://www.postgresql.org/docs/)
- [Apache Spark](https://spark.apache.org/docs/latest/) · [Apache Flink](https://nightlies.apache.org/flink/flink-docs-stable/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Apache Kafka](https://kafka.apache.org/documentation/)
- [Databricks](https://docs.databricks.com/) · [Delta Lake](https://docs.delta.io/) · [Apache Iceberg](https://iceberg.apache.org/docs/latest/)
- [Google Cloud BigQuery](https://cloud.google.com/bigquery/docs) · [Azure Data Factory](https://learn.microsoft.com/azure/data-factory/) · [AWS S3 / EMR / Redshift](https://docs.aws.amazon.com/)
- [Terraform](https://developer.hashicorp.com/terraform/docs) · [dbt](https://docs.getdbt.com/) · [Great Expectations](https://docs.greatexpectations.io/) · [Snowflake](https://docs.snowflake.com/) · [Neo4j](https://neo4j.com/docs/)

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii)) — Data Science / Machine Learning / Data Engineering
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Portfolio:** [luchoxiii.github.io](https://luchoxiii.github.io)
- **Licencia:** Publicado bajo la licencia oficial **[MIT License](LICENSE)** (`Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de la licencia.
