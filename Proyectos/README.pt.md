# Portfólio de Data Engineering — 28 Projetos

> **Idioma:** [Español](readme.md) | [English](README.en.md) | [Français](README.fr.md) | **Português**

![Data Engineering](https://img.shields.io/badge/Área-Data%20Engineering-1565C0)
![Projetos](https://img.shields.io/badge/Projetos-28-2E7D32)
![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-Avançado-4479A1?logo=postgresql&logoColor=white)
![Cloud](https://img.shields.io/badge/Cloud-AWS%20%7C%20Azure%20%7C%20GCP-orange)

Coleção de **28 projetos práticos de Data Engineering**, do nível Júnior ao Sênior, além de domínios especializados. O objetivo é construir soluções reproduzíveis e documentadas cobrindo ingestão, processamento batch e streaming, armazenamento, modelagem dimensional, orquestração, qualidade de dados, governança, segurança e deploy em cloud e multi-cloud.

> **Abordagem:** cada projeto evolui de um exercício funcional para uma solução manutenível, observável, segura e implantável. Serviços em nuvem podem gerar custos; utilize camadas gratuitas, orçamentos e recursos temporários sempre que aplicável.

---

## Índice

- [Objetivos](#objetivos)
- [Tecnologias](#tecnologias)
- [Estrutura sugerida do repositório](#estrutura-sugerida-do-repositório)
- [Nível Júnior (01–05)](#nível-júnior)
- [Nível Pleno / Semi-Senior (06–10)](#nível-pleno--semi-senior)
- [Nível Sênior (11–15)](#nível-sênior)
- [Cinco projetos avançados adicionais (16–20)](#cinco-projetos-avançados-adicionais)
- [Projetos adicionais: Snowflake, grafos, GraphRAG e setores (21–28)](#projetos-adicionais-snowflake-grafos-graphrag-e-setores)
- [Padrões de arquitetura](#padrões-de-arquitetura)
- [Qualidade, segurança e observabilidade](#qualidade-segurança-e-observabilidade)
- [Critérios de conclusão](#critérios-de-conclusão)
- [Plano de implementação](#plano-de-implementação)
- [Recursos oficiais](#recursos-oficiais)
- [Licença](#licença)
- [Autor](#autor)

---

## Objetivos

1. Projetar pipelines ETL e ELT confiáveis.
2. Integrar fontes estruturadas, semiestruturadas e APIs.
3. Construir Data Lakes, Data Warehouses e arquiteturas Lakehouse.
4. Processar grandes volumes de dados com Spark e PySpark.
5. Implementar processamento batch e streaming.
6. Orquestrar fluxos, gerenciar dependências e retentativas.
7. Aplicar testes automatizados, validações e controles de qualidade.
8. Incorporar segurança, governança, linhagem e observabilidade.
9. Automatizar infraestrutura (IaC) e implantações (CI/CD).
10. Documentar decisões técnicas e demonstrar resultados reproduzíveis.

## Tecnologias

| Área | Tecnologias e ferramentas |
| :--- | :--- |
| Linguagens | Python, SQL, Scala, Java, Bash |
| Processamento | Pandas, PyArrow, Apache Spark, PySpark, Apache Flink, Apache Beam |
| Cloud | AWS, Microsoft Azure, Google Cloud Platform (GCP) |
| Data Warehouse | BigQuery, Snowflake, Amazon Redshift, Azure SQL, PostgreSQL |
| Lakehouse | Databricks, Delta Lake, Apache Iceberg |
| Grafos e GraphRAG | Neo4j, Cypher, Graph Data Science, índices vetoriais, LLM |
| Armazenamento | Amazon S3, Azure Data Lake Storage Gen2, Google Cloud Storage |
| Streaming | Apache Kafka, Amazon Kinesis, Google Pub/Sub, Dataflow |
| Orquestração | Apache Airflow, Azure Data Factory |
| Transformações | dbt, SQL |
| Qualidade e governança | Great Expectations, Unity Catalog, Microsoft Purview, Dataplex |
| DevOps | Docker, Podman, Kubernetes, GitHub Actions, Terraform |
| Visualização | Power BI, Tableau, Looker Studio |
| Formatos | CSV, JSON, Avro, Parquet, GeoParquet |

## Estrutura sugerida do repositório

```text
data-engineering-portfolio/
├── README.md
├── docs/
├── projects/
│   ├── junior/          (01 a 05)
│   ├── semi-senior/     (06 a 10, 23)
│   ├── senior/          (11 a 15)
│   ├── advanced/        (16 a 20)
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

Cada projeto deve ser autônomo, com seu próprio `README.md`, configuração, código-fonte, testes e diagrama de arquitetura.

---

# Nível Júnior

## 01. Pipeline ETL de vendas no varejo
- **Objetivo:** Construir um pipeline ETL idempotente que lê arquivos CSV de vendas, limpa/valida registros, coloca linhas inválidas em quarentena e carrega no PostgreSQL.
- **Tecnologias:** Python, Pandas, PostgreSQL, SQL, Docker / Podman.

## 02. Data Lake básico na GCP
- **Objetivo:** Criar um Data Lake no Google Cloud com zonas `raw` e `processed`, convertendo CSV/JSON para Parquet particionado com PyArrow e expondo no BigQuery.
- **Tecnologias:** Google Cloud Storage, BigQuery, Python, PyArrow.

## 03. Integração com Azure Data Factory
- **Objetivo:** Integrar dados via pipelines parametrizados no Azure Data Factory (ADF), ADLS Gen2 e Azure SQL Database usando Managed Identity e Key Vault.
- **Tecnologias:** Azure Data Factory, ADLS Gen2, Azure SQL Database, Python.

## 04. Data Warehouse de varejo
- **Objetivo:** Projetar um Data Warehouse em esquema estrela (vendas, produtos, clientes, lojas e datas) com cargas incrementais e consultas analíticas para BI.
- **Tecnologias:** PostgreSQL / SQL Server, SQL, Python, Power BI.

## 05. Ingestão de múltiplas APIs
- **Objetivo:** Consumir pelo menos três APIs REST (paginação, timeouts, retries e rate limits), normalizar JSONs e persistir em PostgreSQL / BigQuery.
- **Tecnologias:** Python, APIs REST, PostgreSQL, BigQuery.

---

# Nível Pleno / Semi-Senior

- **06. Lakehouse com Databricks e Delta Lake** — Arquitetura Medallion (Bronze/Silver/Gold), transações ACID e Unity Catalog.
- **07. Data Warehouse avançado no BigQuery** — Modelos dbt, testes, particionamento/clustering e Looker Studio.
- **08. Processamento distribuído com Spark** — PySpark, particionamento, skew, planos de execução e benchmarks.
- **09. Streaming com Kafka e GCP** — Produtores, validação de eventos, Pub/Sub, Dataflow e BigQuery.
- **10. DataOps e orquestração** — Apache Airflow, Docker, dbt, testes automatizados e CI/CD no GitHub Actions.

---

# Nível Sênior

- **11. Lakehouse corporativo multi-cloud** — AWS S3, ADLS Gen2, GCS, Delta Lake / Iceberg e Terraform.
- **12. Plataforma fintech em tempo real** — Kafka, Flink, detecção de anomalias, idempotência e trilha de auditoria (dados sintéticos).
- **13. Governança e qualidade de dados** — Catálogo, glossário, classificação, Great Expectations, linhagem e RBAC.
- **14. DevSecOps e Infraestrutura como Código** — Terraform multi-ambiente (`dev`, `staging`, `prod`), análise de segurança e gestão de segredos.
- **15. Plataforma de dados ponta a ponta** — Batch + streaming, Lakehouse, orquestração, qualidade, governança e observabilidade.

---

# Cinco projetos avançados adicionais

- **16. Data Lake de e-commerce** — ~1 milhão de registros, AWS S3, Glue/PySpark, Parquet particionado e benchmarks no Athena.
- **17. Pipeline IoT em streaming** — 100 sensores simulados, Amazon Kinesis, AWS Lambda, S3 e alertas SNS.
- **18. Data Warehouse financeiro** — Amazon Redshift, S3 `COPY`, Redshift Spectrum e otimização de sort/dist keys.
- **19. Feature Engineering para Machine Learning** — AWS EMR, PySpark, variáveis RFM/temporais sem data leakage e SageMaker Feature Store.
- **20. Capstone: plataforma de dados corporativa** — Solução completa integrando batch, streaming, DWH, IaC, CI/CD e monitoramento.

---

# Projetos adicionais: Snowflake, grafos, GraphRAG e setores

Estes oito projetos **já estão implementados** no repositório, com código, testes e README próprio:

- **21. Grafo de compras no Neo4j** ([`data-science/21-neo4j-retail-graph`](data-science/21-neo4j-retail-graph)) — Recomendação por similaridade de Jaccard e comunidades Louvain.
- **22. GraphRAG com Neo4j** ([`data-science/22-graphrag-neo4j`](data-science/22-graphrag-neo4j)) — Busca vetorial combinada com grafo de conhecimento extraído por LLM e citações.
- **23. ELT no Snowflake** ([`semi-senior/23-snowflake-elt`](semi-senior/23-snowflake-elt)) — `COPY INTO`, Streams & Tasks, quarentena, Dynamic Tables e Resource Monitor.
- **24. Risco de mercado e backtesting** ([`finanzas/24-market-risk-backtesting`](finanzas/24-market-risk-backtesting)) — VaR/CVaR/drawdown, estratégia sem look-ahead e teste de Kupiec.
- **25. NLP: classificação de tickets** ([`data-science/25-nlp-ticket-classification`](data-science/25-nlp-ticket-classification)) — TF-IDF + regressão logística, mascaramento de PII e revisão manual.
- **26. Pipeline geoespacial** ([`geoespacial/26-geospatial-pipeline`](geoespacial/26-geospatial-pipeline)) — Validação de CRS, reprojeção métrica, joins espaciais e GeoParquet.
- **27. Oil & Gas: curvas de declínio** ([`energia/27-oil-gas-decline-curves`](energia/27-oil-gas-decline-curves)) — Curvas de Arps, estimativa de EUR P90/P50/P10 e alertas de desempenho.
- **28. Mineração: modelo de teores** ([`mineria/28-mining-grade-model`](mineria/28-mining-grade-model)) — QA/QC de sondagens, variograma, krigagem ordinária vs IDW e curva tonelagem-teor.

---

## Padrões de arquitetura

Separação de responsabilidades, idempotência, reprocessamento por data/partição, escalabilidade, portabilidade, configuração externa e contratos de dados.

## Qualidade, segurança e observabilidade

- **Qualidade:** completude, unicidade, validação de tipos/faixas, integridade referencial e quarentena de registros inválidos.
- **Segurança (OWASP):** zero segredos no repositório, variáveis de ambiente / cofres de segredos, menor privilégio & RBAC, criptografia em trânsito e em repouso, containers non-root e auditoria.
- **Observabilidade:** ID de execução, timestamps, contagem de registros, duração, status, retries e alertas de SLA/SLO.

## Critérios de conclusão

- [ ] README próprio (objetivo, escopo, pré-requisitos) e diagrama de arquitetura
- [ ] Código versionado, dados de exemplo e instruções de instalação/execução
- [ ] Testes unitários, de integração e de segurança
- [ ] Validações de qualidade, tratamento de erros, logs e configuração segura
- [ ] Consultas analíticas de exemplo, limitações, melhorias e estimativa de custos cloud

## Plano de implementação

| Etapa | Projetos | Resultado esperado |
| :--- | :--- | :--- |
| Fundamentos | 01–05 | ETL, SQL, APIs, armazenamento e modelagem dimensional |
| Processamento & Cloud | 06–10 | Lakehouse, BigQuery, Spark, streaming e DataOps |
| Arquitetura Corporativa | 11–15 | Multi-cloud, fintech, governança, DevSecOps e plataforma completa |
| Especialização | 16–20 | E-commerce, IoT, finanças, ML features e capstone |
| Grafos, Snowflake & Setores | 21–28 | Neo4j, GraphRAG, Snowflake, finanças, NLP, GIS, Oil & Gas e mineração |

## Recursos oficiais

[Python](https://docs.python.org/3/) · [PostgreSQL](https://www.postgresql.org/docs/) · [Apache Spark](https://spark.apache.org/docs/latest/) · [Apache Airflow](https://airflow.apache.org/docs/) · [Apache Kafka](https://kafka.apache.org/documentation/) · [Databricks](https://docs.databricks.com/) · [Delta Lake](https://docs.delta.io/) · [BigQuery](https://cloud.google.com/bigquery/docs) · [Azure Data Factory](https://learn.microsoft.com/azure/data-factory/) · [Terraform](https://developer.hashicorp.com/terraform/docs) · [dbt](https://docs.getdbt.com/)

## Licença

Este repositório pode ser publicado sob a licença **MIT** após adicionar um arquivo `LICENSE` e verificar as licenças dos conjuntos de dados utilizados.

---

## Autor

**Luciano — Data Science / Machine Learning / Data Engineering**

- GitHub: [@luchoxiii](https://github.com/luchoxiii)
- Portfolio: [luchoxiii.github.io](https://luchoxiii.github.io)
