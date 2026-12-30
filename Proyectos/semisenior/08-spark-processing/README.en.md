# 08. Distributed Data Processing with Apache Spark & PySpark

> **Language:** [Español](README.md) | **English**

Multi-format distributed processing pipeline (**CSV + JSON Lines + Parquet**) targeting **Apache Spark / PySpark 3.5+** on **AWS EMR** or **Azure Databricks**, engineered to diagnose **data skew**, benchmark **unoptimized vs optimized** strategies (Broadcast Join, Salting, AQE, Predicate Pushdown, Column Pruning, Early Aggregation, and Window functions), and export **Hive-partitioned Snappy Parquet**.

Includes both **production PySpark job & notebook artifacts** (`src/spark_processing/spark_job.py`, `notebooks/01_distributed_spark_benchmark.py`, and OpenJDK 17 `Containerfile.spark`) and a **zero-JVM local benchmark & skew engine (`--engine local`)** so you can reproduce skewed datasets, compare latency/memory/compression, and verify numerical equivalence locally at zero cloud cost.

## Architecture Pattern

- **Pattern:** **In-Memory Distributed Batch Processing (Spark Transformation DAG: Multi-Format Data Lake → Skew-Mitigated Processing → Hive-Partitioned Parquet)**.
- **Why this pattern:** solves high-volume shuffle bottlenecks and hot-key skew via **Adaptive Query Execution (AQE)**, **Broadcast Hash Joins** for small dimensions, **Salting** for skewed keys, and **Hive-partitioned Snappy Parquet** output for low-cost analytics.

## Processing Flow

```mermaid
flowchart LR
    A["orders.csv (controlled skew)"] --> D["Quality Gate + Quarantine (CWE-1236)"]
    B["web_events.jsonl (clickstream)"] --> E["Early Aggregation by order_id"]
    C["products.parquet & stores.parquet"] --> F["Broadcast Join (small dimensions)"]
    D --> G["Skew Diagnostics + Salting (customer_id#salt)"]
    E --> G
    F --> G
    G --> H["Analytical Windows\n(7d Rolling Revenue + Category Dense Rank)"]
    H --> I["Hive-Partitioned Snappy Parquet\norder_year=YYYY/order_month=MM/"]
```

## Project Structure

```text
08-spark-processing/
├── README.md / README.en.md
├── .env.example · Containerfile · Containerfile.spark · pyproject.toml
├── notebooks/               # 01_distributed_spark_benchmark.py
├── scripts/                 # submit_emr_step.{ps1,sh}, databricks_job.json
├── src/spark_processing/    # config, data_generator, skew_analysis, parquet_io, local_engine, spark_job, spark_validator, security, pipeline, logger
└── tests/                   # Skew/salting, numerical equivalence, Hive Parquet, Polars/Rust & OWASP tests
```

## Architectural Decisions (ADR), Optimization Matrix & Rust/Polars Acceleration

- **Pluggable Execution Engines (`--engine local|polars|spark`):** compares the unoptimized baseline against native multi-threaded **Polars (Rust/Arrow)** + **`portfolio_fast_core`** (Rust CRC32 salting & `CWE-1236`) and real **PySpark 3.5 + OpenJDK 17** (`Containerfile.spark`), verifying **exact numerical equivalence** across engines.

| Dimension | Unoptimized Path | Optimized Path | Technical Impact |
| :--- | :--- | :--- | :--- |
| **Reads & Columns** | Full scan including `extra_notes` | Early **Column Pruning** on CSV & Parquet | Lower I/O and memory footprint |
| **Filtering** | Filter `status == 'completed'` after joins | **Predicate Pushdown** before joins | Drops cancelled orders pre-shuffle |
| **Joins** | Shuffle/Sort-Merge + 1:N event fan-out | **Broadcast Join** (`F.broadcast`) + **Early Aggregation** | Eliminates small-table shuffles & row explosion |
| **Data Skew** | Direct hash on skewed `customer_id` (45%) | **Deterministic Salting** + **AQE `skewJoin`** | Cuts `skew_ratio` from ~4.3× down to ~1.1× |
| **Storage** | Uncompressed CSV + JSONL | **Hive-Partitioned Snappy Parquet** (`order_year`/`order_month`) | High compression + partition pruning in Athena/Spark/BQ |

## OWASP Security Controls

- **A01 (`CWE-22`):** `safe_subpath()` prevents Path Traversal and blocks `=` unless `allow_hive=True`; `validate_run_id()` protects quarantine file names.
- **A02 (`CWE-798`):** zero hardcoded cloud secrets; `spark_validator.py` scans `spark_job.py`, `notebooks/`, and `scripts/` for AWS `AKIA...`, Databricks `dapi...`, `AccountKey=`, and private keys.
- **A03 / A04 / A05:** strict AWS/S3 regex validation, `[ValidatePattern]` on EMR scripts, Unicode/newline-safe CSV Formula Injection sanitization (`CWE-1236`), `MAX_INPUT_FILE_MB` limit, and non-root `USER appuser` in both `Containerfile` and `Containerfile.spark`.

## Setup & Local Execution

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
pip install -e . --no-deps
Copy-Item .env.example .env

# 1. Validate PySpark artifacts, optimization patterns & OWASP controls
spark-benchmark --validate-spark

# 2. Run full skew + optimization benchmark (12,000 orders, 45% hot-key skew)
spark-benchmark --rows 12000 --skew-ratio 0.45 --partitions 8 --salt-buckets 8 --json-summary

# 3. Run unit, skew, benchmark & OWASP red-team tests
pytest -v
```

## Cloud Deployment & Data Loading (Multi-Cloud: AWS EMR, Microsoft Azure Databricks/HDInsight & GCP Dataproc Serverless)

> **Native vs. Portable Coverage:** `src/spark_processing/spark_job.py` **natively** supports multi-cloud object-store URIs (`s3a://` on AWS, `abfss://` on Azure, and `gs://` on GCP) with AQE, `skewJoin`, Broadcast Join, and Hive-partitioned Snappy Parquet output. The repository ships built-in deployment artifacts for **AWS EMR** (`scripts/submit_emr_step.ps1`, `scripts/submit_emr_step.sh`) and **Azure Databricks** (`scripts/databricks_job.json`, `notebooks/01_distributed_spark_benchmark.py`), while the exact same `spark_job.py` runs unmodified on **GCP Dataproc Serverless** (or Dataproc on GCE / GCP Databricks).

### Multi-Cloud Service Mapping Table

| Layer / Capability | Amazon Web Services (AWS — **Native**) | Microsoft Azure (**Native Databricks / Portable**) | Google Cloud Platform (GCP — **Portable / Native `gs://`**) |
| :--- | :--- | :--- | :--- |
| **Raw / Curated Storage** | Amazon S3 (`s3a://<BUCKET>/raw/`, `curated/orders_analytics/`, `quarantine/`) with SSE-S3 | ADLS Gen2 (`abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/`, `curated`, `quarantine`) | Google Cloud Storage (`gs://<BUCKET>/raw/`, `curated/orders_analytics/`, `quarantine/`) with PAP + UBLA |
| **Distributed Spark Compute** | **AWS EMR** (`scripts/submit_emr_step.{ps1,sh}`) or **EMR Serverless** (`spark_job.py`) | **Azure Databricks** (`scripts/databricks_job.json` + `notebooks/01_distributed_spark_benchmark.py`) · Alternative: Synapse Spark / HDInsight on AKS | **GCP Dataproc Serverless (`gcloud dataproc batches submit pyspark`)** or Dataproc Cluster (`spark_job.py`) |
| **Catalog & SQL Serving** | AWS Glue Data Catalog + **Amazon Athena** over Hive Parquet (`order_year`/`order_month`) | Unity Catalog / Databricks SQL Warehouse · Synapse Serverless SQL | Dataproc Metastore + **BigQuery External / BigLake Tables** over Hive Parquet |
| **Secrets & IAM Auth** | IAM Role / Instance Profile + AWS SSO (`aws sso login`) + AWS Secrets Manager | Microsoft Entra ID (`az login` / Managed Identity) + Databricks OAuth + Azure Key Vault | ADC / Workload Identity Federation + Least-Privilege Service Account + GCP Secret Manager |
| **Monitoring & Spark UI** | EMR Spark History Server + Amazon CloudWatch Logs / Metrics | Databricks Spark UI / Ganglia + Azure Monitor / Log Analytics | Dataproc Persistent History Server + Cloud Logging / Cloud Monitoring |

**Prerequisite (generate the 4 reproducible multi-format datasets: `orders.csv`, `web_events.jsonl`, `products.parquet`, `stores.parquet`):**

```powershell
spark-benchmark --validate-spark
spark-benchmark --rows 100000 --skew-ratio 0.45 --partitions 8 --salt-buckets 8
```

---

### AWS Integration

**Built-in repo support** (`scripts/submit_emr_step.ps1`, `scripts/submit_emr_step.sh`, `src/spark_processing/spark_job.py`).

1. **Authenticate via IAM Role / AWS SSO (no static `AKIA...` keys) and create a private SSE-S3 encrypted bucket:**

   ```powershell
   aws sso login --profile <AWS_PROFILE>
   aws s3 mb "s3://<BUCKET>" --region <AWS_REGION>
   aws s3api put-public-access-block --bucket "<BUCKET>" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   aws s3 sync data/generated/ "s3://<BUCKET>/raw/" --sse AES256 --region <AWS_REGION>
   ```

2. **Submit the hardened Spark step to AWS EMR (uploads `src/spark_processing/spark_job.py` with SSE AES256, AQE & `skewJoin`):**

   ```powershell
   .\scripts\submit_emr_step.ps1 -ClusterId "<CLUSTER_ID>" -BucketName "<BUCKET>" -Region "<AWS_REGION>" -Partitions 8 -SaltBuckets 8
   ```

   *(On Linux/macOS: `./scripts/submit_emr_step.sh <CLUSTER_ID> <BUCKET> <AWS_REGION>`)*
   *(Serverless option — **EMR Serverless**: upload `src/spark_processing/spark_job.py` to `s3://<BUCKET>/jobs/spark_job.py` and submit via `aws emr-serverless start-job-run --application-id <APP_ID> --execution-role-arn arn:aws:iam::<ACCOUNT_ID>:role/<EMR_ROLE>` with the same `--input-base s3a://<BUCKET>/raw`, `--output-base s3a://<BUCKET>/curated/orders_analytics`, and `--quarantine-base s3a://<BUCKET>/quarantine/orders_rejected` arguments.)*

3. **Verify Hive-partitioned Parquet outputs on S3 and query via Amazon Athena / Glue:**

   ```powershell
   aws s3 ls "s3://<BUCKET>/curated/orders_analytics/" --recursive
   ```

---

### Microsoft Azure Integration

**Built-in repo support for Azure Databricks** (`scripts/databricks_job.json`, `notebooks/01_distributed_spark_benchmark.py`) + **portable equivalent** on Synapse Spark / HDInsight on AKS.

1. **Authenticate via Microsoft Entra ID (`az login` / Managed Identity) and Databricks CLI OAuth:**

   ```powershell
   az login
   az account set --subscription "<SUBSCRIPTION_ID>"
   databricks auth login --host "https://adb-<WORKSPACE_ID>.<RAND>.azuredatabricks.net"
   ```

2. **Provision ADLS Gen2 (hierarchical namespace enabled) and upload `data/generated/` with Entra ID (`--auth-mode login`):**

   ```powershell
   az storage account create --name "<STORAGE_ACCOUNT>" --resource-group "<RG>" --location "<AZURE_LOCATION>" `
     --sku Standard_LRS --kind StorageV2 --hns true --allow-blob-public-access false
   az storage fs create --name "raw" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az storage fs create --name "curated" --account-name "<STORAGE_ACCOUNT>" --auth-mode login
   az storage fs create --name "quarantine" --account-name "<STORAGE_ACCOUNT>" --auth-mode login

   az storage fs directory upload --account-name "<STORAGE_ACCOUNT>" --file-system "raw" `
     --source "data/generated" --destination-path "retail" --recursive --auth-mode login
   ```

3. **Import the benchmark notebook and create/run the distributed Azure Databricks job (`scripts/databricks_job.json`):**

   ```powershell
   databricks workspace import "/Workspace/Users/<SP_OR_USER>/08-spark-processing/01_distributed_spark_benchmark" `
     --file "notebooks/01_distributed_spark_benchmark.py" --language PYTHON --overwrite
   # Update `<STORAGE_ACCOUNT>` and `notebook_path` in your deployment copy of scripts/databricks_job.json
   databricks jobs create --json @scripts/databricks_job.json
   ```

4. **Secrets & non-Databricks alternative (HDInsight on AKS / Synapse Spark):** store sensitive settings in **Azure Key Vault** (`az keyvault create --enable-rbac-authorization true`). As a portable alternative, submit `src/spark_processing/spark_job.py` to **Azure Synapse Spark** or **HDInsight on AKS** using `--input-base abfss://raw@<STORAGE_ACCOUNT>.dfs.core.windows.net/retail`, `--output-base abfss://curated@<STORAGE_ACCOUNT>.dfs.core.windows.net/orders_analytics`, and `--quarantine-base abfss://quarantine@<STORAGE_ACCOUNT>.dfs.core.windows.net/orders_rejected`.

---

### Google Cloud Platform (GCP) Integration

**Direct execution of `src/spark_processing/spark_job.py` against Cloud Storage (`gs://`) via Dataproc Serverless (zero cluster management).**

1. **Authenticate via ADC / Workload Identity Federation and create a private GCS bucket (UBLA + PAP):**

   ```powershell
   gcloud auth login
   gcloud auth application-default login
   gcloud config set project "<PROJECT_ID>"
   gcloud services enable dataproc.googleapis.com storage.googleapis.com --project="<PROJECT_ID>"

   gcloud storage buckets create "gs://<BUCKET>" --project="<PROJECT_ID>" --location="<GCP_REGION>" `
     --uniform-bucket-level-access --public-access-prevention
   ```

2. **Upload multi-format datasets (`data/generated/`) and `src/spark_processing/spark_job.py` to GCS:**

   ```powershell
   gcloud storage cp --recursive data/generated/* "gs://<BUCKET>/raw/"
   gcloud storage cp src/spark_processing/spark_job.py "gs://<BUCKET>/jobs/spark_job.py"
   ```

3. **Submit the hardened PySpark batch to Google Cloud Dataproc Serverless (least-privilege Service Account, AQE & `skewJoin`):**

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

4. **Verify Hive-partitioned Parquet outputs on GCS and serve via BigQuery / BigLake:**

   ```powershell
   gcloud storage ls --recursive "gs://<BUCKET>/curated/orders_analytics/"
   ```

   *(Attach a BigLake external table with `hive_partitioning_mode=AUTO` over `gs://<BUCKET>/curated/orders_analytics/` for serverless SQL with `order_year`/`order_month` partition pruning.)*

## Container Execution (Podman or Docker)

```powershell
# Lightweight container (Arrow/Pandas benchmark engine, no JVM)
podman build -t spark-processing:latest -f Containerfile .
podman run --rm --env-file .env spark-processing:latest --rows 25000 --json-summary

# Real PySpark 3.5 + OpenJDK 17 container (`--engine spark`)
podman build -t spark-processing-jvm:latest -f Containerfile.spark .
podman run --rm --env-file .env spark-processing-jvm:latest --engine spark --rows 20000 --json-summary
```

---

## Authorship, Supervision & License

- **Author & Maintainer:** **Lucho** ([@luchoxiii](https://github.com/luchoxiii))
- **Official Repository:** [github.com/luchoxiii/Data-Engineering](https://github.com/luchoxiii/Data-Engineering)
- **License:** Published under the supervision and license of the **luchoxiii/Data-Engineering** repository (**MIT License** — `Copyright (c) 2026 Lucho (@luchoxiii)`). Any use, redistribution, or modification must retain this attribution and comply with the official repository license terms.
