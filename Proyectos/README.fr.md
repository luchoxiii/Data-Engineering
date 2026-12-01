# Portfolio de Data Engineering — 28 Projets

> **Langue :** [Español](readme.md) | [English](README.en.md) | **Français** | [Português](README.pt.md)

![Data Engineering](https://img.shields.io/badge/Domaine-Data%20Engineering-1565C0)
![Projets](https://img.shields.io/badge/Projets-28-2E7D32)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Avancé-4479A1?logo=postgresql&logoColor=white)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP-orange)

Collection de **28 projets pratiques de Data Engineering**, du niveau Junior au niveau Senior, incluant des domaines spécialisés. L'objectif est de concevoir des solutions reproductibles et documentées couvrant l'ingestion, le traitement batch et streaming, le stockage, la modélisation dimensionnelle, l'orchestration, la qualité des données, la gouvernance, la sécurité et le déploiement cloud / multi-cloud.

> **Approche :** chaque projet évolue d'un exercice fonctionnel vers une solution maintenable, observable, sécurisée et déployable. Les services cloud peuvent engendrer des coûts ; privilégiez les offres gratuites, les budgets et les ressources temporaires.

---

## Sommaire

- [Objectifs](#objectifs)
- [Technologies](#technologies)
- [Structure suggérée du dépôt](#structure-suggérée-du-dépôt)
- [Niveau Junior (01–05)](#niveau-junior)
- [Niveau Confirmé / Semi-Senior (06–10)](#niveau-confirmé--semi-senior)
- [Niveau Senior (11–15)](#niveau-senior)
- [Cinq projets avancés supplémentaires (16–20)](#cinq-projets-avancés-supplémentaires)
- [Projets additionnels : Snowflake, graphes, GraphRAG et secteurs (21–28)](#projets-additionnels--snowflake-graphes-graphrag-et-secteurs)
- [Standards d'architecture](#standards-darchitecture)
- [Qualité, sécurité et observabilité](#qualité-sécurité-et-observabilité)
- [Critères de complétion](#critères-de-complétion)
- [Plan de mise en œuvre](#plan-de-mise-en-œuvre)
- [Ressources officielles](#ressources-officielles)
- [Licence](#licence)
- [Auteur](#auteur)

---

## Objectifs

1. Concevoir des pipelines ETL et ELT fiables.
2. Intégrer des sources structurées, semi-structurées et des APIs.
3. Construire des Data Lakes, Data Warehouses et architectures Lakehouse.
4. Traiter de grands volumes de données avec Spark et PySpark.
5. Mettre en œuvre le traitement batch et temps réel (streaming).
6. Orchestrer les flux, gérer les dépendances et les reprises sur erreur.
7. Appliquer des tests automatisés et des contrôles de qualité des données.
8. Intégrer la sécurité, la gouvernance, le lignage et l'observabilité.
9. Automatiser l'infrastructure (IaC) et les déploiements (CI/CD).
10. Documenter les choix techniques et démontrer des résultats reproductibles.

## Technologies

| Domaine | Technologies et outils |
| :--- | :--- |
| Langages | Python, SQL, Scala, Java, Bash |
| Traitement | Pandas, PyArrow, Apache Spark, PySpark, Apache Flink, Apache Beam |
| Cloud | AWS, Microsoft Azure, Google Cloud Platform (GCP) |
| Data Warehouse | BigQuery, Snowflake, Amazon Redshift, Azure SQL, PostgreSQL |
| Lakehouse | Databricks, Delta Lake, Apache Iceberg |
| Graphes et GraphRAG | Neo4j, Cypher, Graph Data Science, index vectoriels, LLM |
| Stockage | Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage |
| Streaming | Apache Kafka, Amazon Kinesis, Google Pub/Sub, Dataflow |
| Orchestration | Apache Airflow, Azure Data Factory |
| Transformations | dbt, SQL |
| Qualité et gouvernance | Great Expectations, Unity Catalog, Microsoft Purview, Dataplex |
| DevOps | Docker, Podman, Kubernetes, GitHub Actions, Terraform |
| Visualisation | Power BI, Tableau, Looker Studio |
| Formats | CSV, JSON, Avro, Parquet, GeoParquet |

## Structure suggérée du dépôt

```text
data-engineering-portfolio/
├── README.md
├── docs/
├── projects/
│   ├── junior/          (01 à 05)
│   ├── semi-senior/     (06 à 10, 23)
│   ├── senior/          (11 à 15)
│   ├── advanced/        (16 à 20)
│   ├── data-science/    (21, 22, 25)
│   ├── finanzas/        (24)
│   ├── geoespacial/     (26)
│   ├── energia/         (27)
│   └── mineria/         (28)
├── scripts/
├── infrastructure/
├── tests/
└── .github/workflows/
```

Chaque projet est autonome avec son propre `README.md`, sa configuration, son code, ses tests et son schéma d'architecture.

---

# Niveau Junior

## 01. Pipeline ETL de ventes retail
- **Objectif :** Construire un pipeline ETL idempotent lisant des fichiers CSV de ventes, nettoyant/validant les données, mettant en quarantaine les lignes invalides et chargeant PostgreSQL.
- **Technologies :** Python, Pandas, PostgreSQL, SQL, Docker / Podman.

## 02. Data Lake basique sur GCP
- **Objectif :** Créer un Data Lake sur Google Cloud avec zones `raw` et `processed`, conversion CSV/JSON vers Parquet partitionné avec PyArrow et exposition dans BigQuery.
- **Technologies :** Google Cloud Storage, BigQuery, Python, PyArrow.

## 03. Intégration avec Azure Data Factory
- **Objectif :** Intégrer des données via des pipelines paramétrés Azure Data Factory (ADF), ADLS Gen2 et Azure SQL avec Managed Identity et Key Vault.
- **Technologies :** Azure Data Factory, ADLS Gen2, Azure SQL Database, Python.

## 04. Data Warehouse retail
- **Objectif :** Concevoir un Data Warehouse en schéma en étoile (ventes, produits, clients, magasins, dates) avec chargements incrémentaux et analyses BI.
- **Technologies :** PostgreSQL / SQL Server, SQL, Python, Power BI.

## 05. Ingestion multi-APIs
- **Objectif :** Consommer au moins trois APIs REST (pagination, timeouts, retries, rate limits), normaliser les JSON et persister dans PostgreSQL / BigQuery.
- **Technologies :** Python, APIs REST, PostgreSQL, BigQuery.

---

# Niveau Confirmé / Semi-Senior

- **06. Lakehouse avec Databricks et Delta Lake** — Architecture Medallion (Bronze/Silver/Gold), ACID et Unity Catalog.
- **07. Data Warehouse avancé sur BigQuery** — Modèles dbt, tests, partitionnement/clustering et Looker Studio.
- **08. Traitement distribué avec Spark** — PySpark, partitionnement, gestion du skew, plans d'exécution et benchmarks.
- **09. Streaming avec Kafka et GCP** — Producteurs, validation de schéma, Pub/Sub, Dataflow et BigQuery.
- **10. DataOps et orchestration** — Apache Airflow, Docker, dbt, tests automatisés et CI/CD GitHub Actions.

---

# Niveau Senior

- **11. Lakehouse d'entreprise multi-cloud** — AWS S3, ADLS Gen2, GCS, Delta Lake / Iceberg et Terraform.
- **12. Plateforme fintech temps réel** — Kafka, Flink, détection d'anomalies, idempotence et historique d'audit (données synthétiques).
- **13. Gouvernance et qualité des données** — Catalogue, glossaire, classification, Great Expectations, lignage et RBAC.
- **14. DevSecOps et Infrastructure as Code** — Terraform multi-environnements (`dev`, `staging`, `prod`), analyse sécurité et gestion des secrets.
- **15. Plateforme de données de bout en bout** — Batch + streaming, Lakehouse, orchestration, qualité, gouvernance et observabilité.

---

# Cinq projets avancés supplémentaires

- **16. Data Lake e-commerce** — ~1M d'enregistrements, AWS S3, Glue/PySpark, Parquet partitionné et benchmarks Athena.
- **17. Pipeline IoT en streaming** — 100 capteurs simulés, Amazon Kinesis, AWS Lambda, S3 et alertes SNS.
- **18. Data Warehouse financier** — Amazon Redshift, S3 `COPY`, Redshift Spectrum, clés de distribution/tri.
- **19. Feature Engineering pour le Machine Learning** — AWS EMR, PySpark, variables RFM/temporelles sans fuite et SageMaker Feature Store.
- **20. Capstone : plateforme de données d'entreprise** — Projet intégral batch, streaming, DWH, IaC, CI/CD et monitoring.

---

# Projets additionnels : Snowflake, graphes, GraphRAG et secteurs

Ces huit projets sont **déjà implémentés** dans le dépôt avec code, tests et README dédié :

- **21. Graphe d'achats dans Neo4j** ([`data-science/21-neo4j-retail-graph`](data-science/21-neo4j-retail-graph)) — Recommandation par similarité de Jaccard et communautés Louvain.
- **22. GraphRAG avec Neo4j** ([`data-science/22-graphrag-neo4j`](data-science/22-graphrag-neo4j)) — Recherche vectorielle + graphe de connaissances extrait par LLM avec citations.
- **23. ELT dans Snowflake** ([`semi-senior/23-snowflake-elt`](semi-senior/23-snowflake-elt)) — `COPY INTO`, Streams & Tasks, quarantaine, Dynamic Tables et Resource Monitor.
- **24. Risque de marché et backtesting** ([`finanzas/24-market-risk-backtesting`](finanzas/24-market-risk-backtesting)) — VaR/CVaR/drawdown, stratégie sans look-ahead et test de Kupiec.
- **25. NLP : classification de tickets** ([`data-science/25-nlp-ticket-classification`](data-science/25-nlp-ticket-classification)) — Classification TF-IDF + régression logistique, masquage PII et revue manuelle.
- **26. Pipeline géospatial** ([`geoespacial/26-geospatial-pipeline`](geoespacial/26-geospatial-pipeline)) — Validation CRS, reprojection métrique, jointures spatiales et GeoParquet.
- **27. Oil & Gas : courbes de déclin** ([`energia/27-oil-gas-decline-curves`](energia/27-oil-gas-decline-curves)) — Courbes d'Arps, estimation EUR P90/P50/P10 et alertes de performance.
- **28. Mines : modèle de teneurs** ([`mineria/28-mining-grade-model`](mineria/28-mining-grade-model)) — QA/QC sondages, variogramme, krigeage ordinaire vs IDW et courbe tonnage-teneur.

---

## Standards d'architecture

Séparation des responsabilités, idempotence, retraitement par date/partition, scalabilité, portabilité, configuration externalisée et contrats de données.

## Qualité, sécurité et observabilité

- **Qualité :** complétude, unicité, validité des types/plages, intégrité référentielle et quarantaine des lignes invalides.
- **Sécurité (OWASP) :** aucun secret dans le dépôt, variables d'environnement / coffres de secrets, moindre privilège & RBAC, chiffrement TLS/au repos, conteneurs non-root et audit.
- **Observabilité :** identifiant d'exécution, horodatages, compteurs de lignes, durée, statut, retries et alertes SLA/SLO.

## Critères de complétion

- [ ] README dédié (objectif, portée, prérequis) et schéma d'architecture
- [ ] Code versionné, données d'exemple et instructions d'installation/déploiement
- [ ] Tests unitaires, d'intégration et de sécurité
- [ ] Contrôles qualité, gestion d'erreurs, logs et configuration sécurisée
- [ ] Requêtes analytiques d'exemple, limites, améliorations et estimation des coûts cloud

## Plan de mise en œuvre

| Étape | Projets | Résultat attendu |
| :--- | :--- | :--- |
| Fondamentaux | 01–05 | ETL, SQL, APIs, stockage et modélisation dimensionnelle |
| Traitement & Cloud | 06–10 | Lakehouse, BigQuery, Spark, streaming et DataOps |
| Architecture d'entreprise | 11–15 | Multi-cloud, fintech, gouvernance, DevSecOps et plateforme complète |
| Spécialisation | 16–20 | E-commerce, IoT, finance, ML features et capstone |
| Graphes, Snowflake & Secteurs | 21–28 | Neo4j, GraphRAG, Snowflake, finance, NLP, SIG, Oil & Gas et mines |

## Ressources officielles

[Python](https://docs.python.org/3/) · [PostgreSQL](https://www.postgresql.org/docs/) · [Apache Spark](https://spark.apache.org/docs/latest/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Apache Kafka](https://kafka.apache.org/documentation/) · [Databricks](https://docs.databricks.com/) · [Delta Lake](https://docs.delta.io/) · [BigQuery](https://cloud.google.com/bigquery/docs) · [Azure Data Factory](https://learn.microsoft.com/azure/data-factory/) · [Terraform](https://developer.hashicorp.com/terraform/docs) · [dbt](https://docs.getdbt.com/)

## Licence

Ce dépôt peut être publié sous licence **MIT** après ajout d'un fichier `LICENSE` et vérification des licences des jeux de données utilisés.

---

## Auteur

**Luciano — Data Science / Machine Learning / Data Engineering**

- GitHub : [@luchoxiii](https://github.com/luchoxiii)
- Portfolio : [luchoxiii.github.io](https://luchoxiii.github.io)
