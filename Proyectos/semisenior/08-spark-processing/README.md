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

## Despliegue y carga en la nube (AWS EMR + S3 o Azure Databricks)

### Opción A — AWS EMR (Cluster o EMR Serverless) + Amazon S3

1. **Autenticarse con AWS CLI (IAM Role / SSO, sin claves `AKIA...` en el código) y subir los archivos fuente a S3:**

   ```powershell
   aws sso login
   aws s3 mb "s3://tu-bucket-spark-08" --region us-east-1
   aws s3api put-public-access-block --bucket "tu-bucket-spark-08" `
     --public-access-block-configuration "BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true"

   # Generar datasets localmente y cargarlos en la zona raw de S3
   spark-benchmark --rows 100000
   aws s3 sync data/generated/ "s3://tu-bucket-spark-08/raw/" --region us-east-1
   ```

2. **Enviar el Step distribuido de PySpark al cluster EMR (con AQE y `skewJoin` habilitados):**

   ```powershell
   .\scripts\submit_emr_step.ps1 -ClusterId "j-XXXXXXXXXXXXX" -BucketName "tu-bucket-spark-08" -Region "us-east-1"
   ```

   *(En Linux/macOS: `./scripts/submit_emr_step.sh j-XXXXXXXXXXXXX tu-bucket-spark-08 us-east-1`)*

3. **Verificar el Parquet particionado generado en S3 y consultar vía Athena / Spark SQL:**

   ```powershell
   aws s3 ls "s3://tu-bucket-spark-08/curated/orders_analytics/" --recursive
   ```

### Opción B — Azure Databricks (Job JSON + Notebook PySpark)

1. Subir el dataset a ADLS Gen2 (`az storage fs file upload --auth-mode login`) y autenticar Databricks CLI con OAuth (`databricks auth login --host "https://<workspace>.azuredatabricks.net"`).
2. Crear y ejecutar el Job distribuido usando `scripts/databricks_job.json`:

   ```powershell
   databricks jobs create --json @scripts/databricks_job.json
   ```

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
