# 08. Procesamiento Distribuido con Apache Spark y PySpark

> **Idioma / Language:** **Español** | [English](README.en.md)

Pipeline de procesamiento distribuido multi-formato (**CSV + JSON Lines + Parquet**) diseñado para **Apache Spark / PySpark 3.5+** en **AWS EMR** o **Azure Databricks**, enfocado en diagnosticar **data skew**, comparar ejecuciones **no optimizadas vs optimizadas** (Broadcast Join, Salting, AQE, Predicate Pushdown, Column Pruning, Early Aggregation y funciones de ventana) y exportar resultados a **Parquet Snappy particionado estilo Hive**.

Incluye tanto el **job PySpark productivo y notebook** (`src/spark_processing/spark_job.py`, `notebooks/01_distributed_spark_benchmark.py` y `Containerfile.spark` con OpenJDK 17 + PySpark) como un **generador reproducible con skew controlado y motor local de benchmark (`--engine local`)** para medir tiempos, memoria, compresión y reducción de skew sin costos cloud ni JVM local.

## Tipo de arquitectura

- **Patrón:** **Procesamiento Batch Distribuido en Memoria (DAG de Transformaciones Spark / Multi-Format Data Lake → Skew-Mitigated Processing → Hive-Partitioned Parquet)**.
- **Por qué esta arquitectura:** resuelve cuellos de botella de gran volumen (shuffles costosos y particiones desequilibradas por claves calientes) mediante **Adaptive Query Execution (AQE)**, **Broadcast Hash Joins** para dimensiones pequeñas, **Salting** sobre claves sesgadas y escritura columnar **Parquet Snappy** particionada para consultas analíticas de bajo costo.

## Arquitectura y flujo de procesamiento

```mermaid
flowchart LR
    A["orders.csv (skew controlado)"] --> D["Calidad + Cuarentena (CWE-1236)"]
    B["web_events.jsonl (clickstream)"] --> E["Early Aggregation por order_id"]
    C["products.parquet & stores.parquet"] --> F["Broadcast Join (dimensiones pequeñas)"]
    D --> G["Diagnóstico de Skew + Salting (customer_id#salt)"]
    E --> G
    F --> G
    G --> H["Ventanas Analíticas\n(Rolling 7d por región + Dense Rank por categoría)"]
    H --> I["Parquet Snappy Particionado\norder_year=YYYY/order_month=MM/"]
```

## Estructura del proyecto

```text
08-spark-processing/
├── README.md / README.en.md
├── .env.example · Containerfile · Containerfile.spark · pyproject.toml
├── notebooks/               # 01_distributed_spark_benchmark.py
├── scripts/                 # submit_emr_step.{ps1,sh}, databricks_job.json
├── src/spark_processing/    # config, data_generator, skew_analysis, parquet_io, local_engine, spark_job, spark_validator, security, pipeline, logger
└── tests/                   # Skew/salting, equivalencia numérica, Parquet Hive, Polars/Rust y OWASP
```

## Decisiones arquitectónicas (ADR) y Aceleración Rust/Polars

- **Motores intercambiables (`--engine local|polars|spark`):** permite comparar el baseline no optimizado, la ejecución nativa multi-hilo en **Polars (Rust/Arrow)** + **`portfolio_fast_core`** (salting CRC32 y sanitización `CWE-1236` en Rust) y el job distribuido real en **PySpark 3.5 + OpenJDK 17** (`Containerfile.spark`), verificando **equivalencia numérica exacta** entre motores.
- **Mitigación explícita de Data Skew:** cuando una clave caliente (`CUST-HOT-0001` = 45%) satura un único executor, combinar **Salting determinístico** + **AQE `skewJoin`** + **Broadcast Join** de dimensiones pequeñas reduce el `skew_ratio` de ~4.3× a ~1.1× y evita *Out-Of-Memory* en shuffles.
- **Escritura columnar Parquet Snappy particionada (`parquet_io.py`):** habilita *partition pruning* por `order_year`/`order_month` en Amazon Athena, Spark SQL, Databricks y BigQuery.

## Decisiones de optimización evaluadas

| Dimensión | Ruta No Optimizada | Ruta Optimizada | Impacto técnico |
| :--- | :--- | :--- | :--- |
| **Lectura y columnas** | Lectura completa de dimensiones + `extra_notes` | **Column Pruning** temprano en CSV y Parquet | Menor I/O y huella de memoria |
| **Filtrado** | Filtro `status == 'completed'` tras joins amplios | **Predicate Pushdown** previo a los joins | Descarta cancelados antes del shuffle |
| **Joins** | Shuffle/Sort-Merge contra dimensiones + 1:N con eventos | **Broadcast Join** (`F.broadcast`) + **Early Aggregation** | Elimina shuffles sobre tablas pequeñas y explosión de filas |
| **Data Skew** | Hash directo sobre `customer_id` (`CUST-HOT-0001` = 45%) | **Salting (`customer_id#0..7`)** + **AQE `skewJoin`** | Reduce el `skew_ratio` de ~4.3x a ~1.1x |
| **Cómputo** | UDF / `apply` fila a fila | Expresiones Catalyst / vectorización NumPy | Aceleración significativa con **equivalencia numérica exacta** |
| **Almacenamiento** | CSV + JSONL sin compresión | **Parquet Snappy particionado** (`order_year`/`order_month`) | Alta compresión + *partition pruning* en Athena/Spark/BigQuery |

## Controles de seguridad OWASP incluidos

- **A01 (`CWE-22`):** `safe_subpath()` bloquea Path Traversal y rechaza `=` salvo con `allow_hive=True`; `validate_run_id()` protege rutas de cuarentena.
- **A02 (`CWE-798`):** cero credenciales hardcodeadas; `spark_validator.py` escanea `spark_job.py`, `notebooks/` y `scripts/` bloqueando claves `AKIA...`, tokens `dapi...`, `AccountKey=` y claves privadas.
- **A03 (`CWE-20`, `CWE-78`, `CWE-1236`):** validación estricta de identificadores AWS/S3, `[ValidatePattern]` / regex en scripts EMR y sanitización anti-CSV Formula Injection ante espacios y saltos Unicode.
- **A04 / A05 (`CWE-400`, `CWE-250`):** `MAX_INPUT_FILE_MB` y contenedores no-root (`USER appuser`, UID `10001`) tanto en `Containerfile` como en `Containerfile.spark`.

## Instalación y ejecución local (sin costo cloud)

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validar artefactos PySpark, mejores prácticas y reglas OWASP
spark-benchmark --validate-spark

# 2. Ejecutar benchmark completo (12,000 pedidos con 45% skew, CSV+JSONL+Parquet -> Parquet Hive)
spark-benchmark --rows 12000 --skew-ratio 0.45 --partitions 8 --salt-buckets 8 --json-summary

# 3. Probar mayor volumen (ej. 100,000 pedidos)
spark-benchmark --rows 100000 --json-summary
```

## Despliegue y carga en la nube (Multi-Cloud: AWS EMR, Microsoft Azure Databricks/HDInsight y GCP Dataproc Serverless)

> **Cobertura nativa vs. portátil:** `src/spark_processing/spark_job.py` soporta **nativamente** URIs multi-cloud (`s3a://` en AWS, `abfss://` en Azure y `gs://` en GCP) con AQE, `skewJoin`, Broadcast Join y escritura Parquet Snappy particionada. El repositorio incluye scripts listos para **AWS EMR** (`scripts/submit_emr_step.ps1`, `scripts/submit_emr_step.sh`) y **Azure Databricks** (`scripts/databricks_job.json`, `notebooks/01_distributed_spark_benchmark.py`), y el mismo `spark_job.py` se despliega directamente en **GCP Dataproc Serverless** (o Dataproc en GCE / GCP Databricks) sin modificar una línea de PySpark.

### Matriz de equivalencias Multi-Cloud

| Capa / Capacidad | Amazon Web Services (AWS — **Nativo**) | Microsoft Azure (**Nativo Databricks / Portátil**) | Google Cloud Platform (GCP — **Portátil / Nativo `gs://`**) |
| :--- | :--- | :--- | :--- |
| **Almacenamiento Raw / Curated** | Amazon S3 (`s3a://<BUCKET>/raw/`, `curated/orders_analytics/`, `quarantine/`) con SSE-S3 | ADLS Gen2 (`abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/`, `curated`, `quarantine`) | Google Cloud Storage (`gs://<BUCKET>/raw/`, `curated/orders_analytics/`, `quarantine/`) con PAP + UBLA |
| **Cómputo Spark Distribuido** | **AWS EMR** (`scripts/submit_emr_step.{ps1,sh}`) o **EMR Serverless** (`spark_job.py`) | **Azure Databricks** (`scripts/databricks_job.json` + `notebooks/01_distributed_spark_benchmark.py`) · Alternativa: Synapse Spark / HDInsight on AKS | **GCP Dataproc Serverless (`gcloud dataproc batches submit pyspark`)** o Dataproc Cluster (`spark_job.py`) |
| **Catálogo y Serving SQL** | AWS Glue Data Catalog + **Amazon Athena** sobre Parquet Hive (`order_year`/`order_month`) | Unity Catalog / Databricks SQL Warehouse · Synapse Serverless SQL | Dataproc Metastore + **BigQuery External / BigLake Tables** sobre Parquet Hive |
| **Secretos e Identidad (IAM)** | IAM Role / Instance Profile + AWS SSO (`aws sso login`) + AWS Secrets Manager | Microsoft Entra ID (`az login` / Managed Identity) + Databricks OAuth + Azure Key Vault | ADC / Workload Identity Federation + Service Account de mínimo privilegio + GCP Secret Manager |
| **Monitoreo y Spark UI** | EMR Spark History Server + Amazon CloudWatch Logs / Metrics | Databricks Spark UI / Ganglia + Azure Monitor / Log Analytics | Dataproc Persistent History Server + Cloud Logging / Cloud Monitoring |

**Paso previo (generar los 4 datasets multi-formato locales reproducibles: `orders.csv`, `web_events.jsonl`, `products.parquet`, `stores.parquet`):**

```powershell
spark-benchmark --validate-spark
spark-benchmark --rows 100000 --skew-ratio 0.45 --partitions 8 --salt-buckets 8
```

---

### Integración en AWS

**Soporte nativo integrado en el repositorio** (`scripts/submit_emr_step.ps1`, `scripts/submit_emr_step.sh`, `src/spark_processing/spark_job.py`).

1. **Autenticación con IAM Role / AWS SSO (cero claves `AKIA...`) y creación de bucket S3 privado con SSE-S3:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   aws s3 sync data/generated/ "s3://<BUCKET>/raw/" --sse AES256 --region <AWS_REGION>
   ```

2. **Enviar el Step distribuido de PySpark al cluster AWS EMR (sube `src/spark_processing/spark_job.py` con SSE AES256, AQE y `skewJoin`):**

   ```powershell
   .\scripts\submit_emr_step.ps1 -ClusterId "<CLUSTER_ID>" -BucketName "<BUCKET>" -Region "<AWS_REGION>" -Partitions 8 -SaltBuckets 8
   ```

   *(En Linux/macOS: `./scripts/submit_emr_step.sh <CLUSTER_ID> <BUCKET> <AWS_REGION>`)*
   *(Alternativa sin cluster fijo — **EMR Serverless**: subir `src/spark_processing/spark_job.py` a `s3://<BUCKET>/jobs/spark_job.py` y lanzar con `aws emr-serverless start-job-run --application-id <APP_ID> --execution-role-arn arn:aws:iam::<ACCOUNT_ID>:role/<EMR_ROLE>` pasando los mismos argumentos `--input-base s3a://<BUCKET>/raw`, `--output-base s3a://<BUCKET>/curated/orders_analytics` y `--quarantine-base s3a://<BUCKET>/quarantine/orders_rejected`.)*

3. **Verificar el Parquet particionado generado en S3 y consultar en Amazon Athena / Glue:**

   ```powershell
   aws s3 ls "s3://<BUCKET>/curated/orders_analytics/" --recursive
   ```

---

### Integración en Microsoft Azure

**Soporte nativo integrado para Azure Databricks** (`scripts/databricks_job.json`, `notebooks/01_distributed_spark_benchmark.py`) + **equivalente portátil** en Synapse Spark / HDInsight on AKS.

1. **Autenticación con Microsoft Entra ID (`az login` / Managed Identity) y Databricks CLI OAuth:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   databricks auth login --host "https://adb-<WORKSPACE_ID>.<RAND>.azuredatabricks.net"
   ```

2. **Aprovisionar ADLS Gen2 (HNS habilitado) y subir `data/generated/` sin claves estáticas (`--auth-mode login`):**

   ```powershell
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "raw" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az storage fs create --name "curated" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az storage fs create --name "quarantine" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "raw" `
     --source "data/generated" --destination-path "retail" --recursive --auth-mode login
   ```

3. **Desplegar el notebook y crear/ejecutar el Job distribuido en Azure Databricks (`scripts/databricks_job.json`):**

   ```powershell
   databricks workspace import "/Workspace/Users/<SP_OR_USER>/08-spark-processing/01_distributed_spark_benchmark" `
     --file "notebooks/01_distributed_spark_benchmark.py" --language PYTHON --overwrite
   # Ajustar `<STORAGE_ACCOUNT>` y `notebook_path` en una copia local de scripts/databricks_job.json (o vía overrides)
   databricks jobs create --json @scripts/databricks_job.json
   ```

4. **Secretos y alternativa sin Databricks (HDInsight on AKS / Synapse Spark):** almacenar configuraciones sensibles en **Azure Key Vault** (`az keyvault create --enable-rbac-authorization true`). Como equivalente portátil, enviar `src/spark_processing/spark_job.py` como job Spark en **Azure Synapse Spark** o **HDInsight on AKS** usando `--input-base abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/retail`, `--output-base abfss://curated@<STORAGE_ACCOUNT>.dfs.core.windows.net/orders_analytics` y `--quarantine-base abfss://quarantine@<STORAGE_ACCOUNT>.dfs.core.windows.net/orders_rejected`.

---

### Integración en Google Cloud Platform (GCP)

**Ejecución directa de `src/spark_processing/spark_job.py` sobre Cloud Storage (`gs://`) con Dataproc Serverless (sin administrar clusters).**

1. **Autenticación con ADC / Workload Identity Federation y creación de bucket GCS privado (UBLA + PAP):**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   gcloud services enable dataproc.googleapis.com storage.googleapis.com --project="<PROJECT_ID>"

   gcloud storage buckets create "gs://<BUCKET>" --project="<PROJECT_ID>" --location="<GCP_REGION>" `
     --uniform-bucket-level-access --public-access-prevention
   ```

2. **Subir los datasets multi-formato (`data/generated/`) y el script productivo `src/spark_processing/spark_job.py` a GCS:**

   ```powershell
   gcloud storage cp --recursive data/generated/* "gs://<BUCKET>/raw/"
   gcloud storage cp src/spark_processing/spark_job.py "gs://<BUCKET>/jobs/spark_job.py"
   ```

3. **Ejecutar el batch PySpark endurecido en Google Cloud Dataproc Serverless (con Service Account de mínimo privilegio, AQE y `skewJoin`):**

   ```powershell
   gcloud dataproc batches submit pyspark "gs://<BUCKET>/jobs/spark_job.py" `
     --project="<PROJECT_ID>" `
     --region="<GCP_REGION>" `
     --deps-bucket="gs://<BUCKET>" `
     --service-account="<DATAPROC_SA>@<PROJECT_ID>.iam.gserviceaccount.com" `
     --subnet="<VPC_SUBNET_WITH_PRIVATE_GOOGLE_ACCESS>" `
     --properties="spark.sql.adaptive.enabled=true,spark.sql.adaptive.skewJoin.enabled=true,spark.sql.ansi.enabled=true,spark.sql.sources.partitionOverwriteMode=dynamic,spark.sql.parquet.compression.codec=snappy" `
     -- `
     --input-base "gs://<BUCKET>/raw" `
     --output-base "gs://<BUCKET>/curated/orders_analytics" `
     --quarantine-base "gs://<BUCKET>/quarantine/orders_rejected" `
     --partitions 8 `
     --salt-buckets 8
   ```

4. **Verificar el Parquet particionado Hive en GCS y exponer en BigQuery / BigLake:**

   ```powershell
   gcloud storage ls --recursive "gs://<BUCKET>/curated/orders_analytics/"
   ```

   *(Crear una tabla externa BigLake con `hive_partitioning_mode=AUTO` apuntando a `gs://<BUCKET>/curated/orders_analytics/` para consultas SQL serverless con partition pruning por `order_year`/`order_month`.)*

## Ejecución en contenedor (Podman o Docker)

```powershell
# Opción 1: Contenedor ligero (motor Arrow/Pandas sin JVM)
podman build -t spark-processing:latest -f Containerfile .
podman run --rm --env-file .env spark-processing:latest --rows 25000 --json-summary

# Opción 2: Contenedor con OpenJDK 17 + PySpark 3.5 real (`--engine spark`)
podman build -t spark-processing-jvm:latest -f Containerfile.spark .
podman run --rm --env-file .env spark-processing-jvm:latest --engine spark --rows 20000 --json-summary
```

## Pruebas (validador PySpark, skew/salting, benchmark y suite OWASP)

```powershell
pytest -v
```

---

## Autoría, Supervisión y Licencia

- **Autor y supervisor:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Repositorio oficial:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **Licencia:** Proyecto publicado bajo la supervisión y licencia del repositorio **luchoxiii/Data-Engineering** (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Cualquier uso, redistribución o modificación debe conservar esta atribución y los términos de licencia del repositorio oficial.
