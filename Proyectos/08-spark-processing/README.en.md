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

## Cloud Deployment & Data Loading (AWS EMR + S3 or Azure Databricks)

### Option A — AWS EMR + Amazon S3

1. **Authenticate via AWS IAM/SSO (no static `AKIA...` keys), create a private S3 bucket, and upload generated multi-format data:**

   ```powershell
   aws sso login
   aws s3 mb "s3://your-spark-bucket-08" --region us-east-1
   aws s3api put-public-access-block --bucket "your-spark-bucket-08" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   spark-benchmark --rows 100000
   aws s3 sync data/generated/ "s3://your-spark-bucket-08/raw/" --region us-east-1
   ```

2. **Submit the Spark step (with AQE & `skewJoin` enabled) to your EMR cluster:**

   ```powershell
   .\scripts\submit_emr_step.ps1 -ClusterId "j-XXXXXXXXXXXXX" -BucketName "your-spark-bucket-08" -Region "us-east-1"
   ```

   *(On Linux/macOS: `./scripts/submit_emr_step.sh j-XXXXXXXXXXXXX your-spark-bucket-08 us-east-1`)*

3. **Verify Hive-partitioned Parquet outputs on S3:**

   ```powershell
   aws s3 ls "s3://your-spark-bucket-08/curated/orders_analytics/" --recursive
   ```

### Option B — Azure Databricks

1. Upload source files to ADLS Gen2 (`az storage fs file upload --auth-mode login`) and authenticate via OAuth (`databricks auth login --host "https://<workspace>.azuredatabricks.net"`).
2. Create and run the distributed job from `scripts/databricks_job.json`:

   ```powershell
   databricks jobs create --json @scripts/databricks_job.json
   ```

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
