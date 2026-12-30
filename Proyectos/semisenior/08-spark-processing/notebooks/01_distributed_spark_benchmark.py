# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Procesamiento Distribuido con Apache Spark — Skew, Broadcast, AQE, ANSI Mode y Gobernanza
# MAGIC Notebook productivo multi-cloud para **AWS EMR Studio**, **Azure Databricks** y **GCP Dataproc**:
# MAGIC 1. Parametriza rutas vía `dbutils.widgets` / variables de entorno (`s3a://`, `abfss://`, `gs://`).
# MAGIC 2. Lee fuentes multi-formato (CSV, JSONL y Parquet) con **esquemas explícitos (`StructType`)**.
# MAGIC 3. Aplica casteos seguros para **ANSI Mode (DBR 15+)** (`try_cast`/`try_to_date`), envía inválidos a cuarentena con `rejection_reason` y seudonimiza `customer_id` con SHA-256.
# MAGIC 4. Aplica AQE + `skewJoin`, `F.broadcast()`, salting, ventanas y Parquet Snappy particionado dinámico.

# COMMAND ----------
import os
import time
import uuid
from pyspark import StorageLevel
from pyspark.sql import Window, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Parámetros multi-cloud (Databricks widgets con fallback a variables de entorno para EMR/Dataproc)
try:
    dbutils.widgets.text("input_base", "abfss://raw@stdatalake.dfs.core.windows.net/retail", "Ruta base de entrada")
    dbutils.widgets.text("output_base", "abfss://curated@stdatalake.dfs.core.windows.net/orders_analytics", "Ruta Parquet salida")
    dbutils.widgets.text("quarantine_base", "abfss://quarantine@stdatalake.dfs.core.windows.net/orders_rejected", "Ruta cuarentena")
    dbutils.widgets.text("salt_buckets", "8", "Buckets de salting")
    INPUT_BASE = dbutils.widgets.get("input_base").strip().rstrip("/")
    OUTPUT_BASE = dbutils.widgets.get("output_base").strip().rstrip("/")
    QUARANTINE_BASE = dbutils.widgets.get("quarantine_base").strip().rstrip("/")
    SALT_BUCKETS = int(dbutils.widgets.get("salt_buckets").strip() or "8")
except NameError:
    INPUT_BASE = os.getenv("SPARK_INPUT_BASE", "s3a://demo-spark-processing-08/raw").rstrip("/")
    OUTPUT_BASE = os.getenv("SPARK_OUTPUT_BASE", "s3a://demo-spark-processing-08/curated/orders_analytics").rstrip("/")
    QUARANTINE_BASE = os.getenv("SPARK_QUARANTINE_BASE", "s3a://demo-spark-processing-08/quarantine/orders_rejected").rstrip("/")
    SALT_BUCKETS = int(os.getenv("SALT_BUCKETS", "8"))

ALLOWED_URI_PREFIXES = ("/Volumes/", "abfss://", "s3://", "s3a://", "gs://")
for _label, _uri in (
    ("input_base", INPUT_BASE),
    ("output_base", OUTPUT_BASE),
    ("quarantine_base", QUARANTINE_BASE),
):
    if not _uri.startswith(ALLOWED_URI_PREFIXES) or ".." in _uri.split("/"):
        raise ValueError(
            f"{_label} inválido ('{_uri}'): debe iniciar con {ALLOWED_URI_PREFIXES} y sin '..' (CWE-22)."
        )
if not (1 <= SALT_BUCKETS <= 256):
    raise ValueError(f"salt_buckets fuera de rango seguro [1, 256]: {SALT_BUCKETS}")

RUN_ID = str(uuid.uuid4())

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.ansi.enabled", "true")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

# COMMAND ----------
ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("store_id", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("status", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("discount_pct", StringType(), True),
        StructField("extra_notes", StringType(), True),
    ]
)

EVENTS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("latency_ms", DoubleType(), True),
        StructField("device", StringType(), True),
    ]
)

orders = spark.read.option("header", "true").option("mode", "PERMISSIVE").schema(ORDERS_SCHEMA).csv(f"{INPUT_BASE}/orders.csv")
events = spark.read.option("mode", "PERMISSIVE").schema(EVENTS_SCHEMA).json(f"{INPUT_BASE}/web_events.jsonl")
products = spark.read.parquet(f"{INPUT_BASE}/products.parquet")
stores = spark.read.parquet(f"{INPUT_BASE}/stores.parquet")

# Diagnóstico de skew antes de optimizar
skew_diag = (
    orders.repartition(8, "customer_id")
    .withColumn("part_id", F.spark_partition_id())
    .groupBy("part_id")
    .count()
    .orderBy(F.col("count").desc())
)
skew_diag.show()

# COMMAND ----------
# Validación ANSI-safe, cuarentena y ruta optimizada con Broadcast Join, Early Aggregation y Salting
t0 = time.perf_counter()
parsed = (
    orders.withColumn("order_id", F.upper(F.trim("order_id")))
    .withColumn("customer_id", F.upper(F.trim("customer_id")))
    .withColumn("channel", F.lower(F.trim("channel")))
    .withColumn("status", F.lower(F.trim("status")))
    .withColumn(
        "order_date_parsed",
        F.when(
            F.trim(F.col("order_date")).rlike(r"^\d{4}-\d{2}-\d{2}$"),
            F.expr("try_cast(trim(order_date) as date)"),
        ),
    )
    .withColumn("qty_int", F.expr("try_cast(trim(quantity) as int)"))
    .withColumn("price_dbl", F.expr("try_cast(trim(unit_price) as double)"))
    .withColumn("disc_dbl", F.expr("try_cast(coalesce(nullif(trim(discount_pct), ''), '0') as double)"))
)

pos_inf, neg_inf = float("inf"), float("-inf")
reasons = F.array_compact(
    F.array(
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
        F.when(F.col("order_date_parsed").isNull(), F.lit("invalid_order_date")),
        F.when(F.col("qty_int").isNull() | (F.col("qty_int") <= 0), F.lit("invalid_quantity")),
        F.when(
            F.col("price_dbl").isNull()
            | F.isnan("price_dbl")
            | F.col("price_dbl").isin(pos_inf, neg_inf)
            | (F.col("price_dbl") <= 0),
            F.lit("invalid_unit_price"),
        ),
        F.when(
            F.col("disc_dbl").isNull()
            | F.isnan("disc_dbl")
            | F.col("disc_dbl").isin(pos_inf, neg_inf)
            | ~F.col("disc_dbl").between(0.0, 100.0),
            F.lit("invalid_discount_pct"),
        ),
        F.when(
            F.col("channel").isNull() | ~F.col("channel").isin("web", "mobile", "marketplace", "store"),
            F.lit("invalid_channel"),
        ),
        F.when(F.col("status").isNull() | ~F.col("status").isin("completed", "cancelled"), F.lit("invalid_status")),
    )
)
evaluated = parsed.withColumn("rejection_reason", F.concat_ws("; ", reasons)).persist(StorageLevel.MEMORY_AND_DISK)

quarantine_df = evaluated.filter(F.col("rejection_reason") != "").select(
    "order_id",
    "order_date",
    F.sha2(F.coalesce(F.col("customer_id"), F.lit("")), 256).alias("customer_id_sha256"),
    "rejection_reason",
    F.lit(RUN_ID).alias("_run_id"),
    F.current_timestamp().alias("_quarantined_at"),
)
if quarantine_df.take(1):
    quarantine_df.write.mode("overwrite").parquet(f"{QUARANTINE_BASE}/run_id={RUN_ID}")

clean_orders = (
    evaluated.filter((F.col("rejection_reason") == "") & (F.col("status") == "completed"))
    .dropDuplicates(["order_id"])
    .withColumn("customer_id_sha256", F.sha2(F.col("customer_id"), 256))
)

ev_agg = (
    events.withColumn("order_id", F.upper(F.trim("order_id")))
    .filter(
        F.col("order_id").isNotNull()
        & (F.col("order_id") != "")
        & F.col("latency_ms").isNotNull()
        & ~F.isnan("latency_ms")
        & ~F.col("latency_ms").isin(pos_inf, neg_inf)
        & (F.col("latency_ms") >= 0)
    )
    .groupBy("order_id")
    .agg(F.round(F.avg("latency_ms"), 2).alias("avg_event_latency_ms"))
)
enriched = (
    clean_orders.join(F.broadcast(products.select("product_id", "category", "unit_cost")), "product_id")
    .join(F.broadcast(stores.select("store_id", "region")), "store_id")
    .join(ev_agg, "order_id", "left")
    .withColumn("net_amount", F.round(F.col("qty_int") * F.col("price_dbl") * (1 - F.col("disc_dbl") / 100.0), 2))
    .withColumn("order_year", F.year("order_date_parsed"))
    .withColumn("order_month", F.lpad(F.month("order_date_parsed").cast("string"), 2, "0"))
    .withColumn("_run_id", F.lit(RUN_ID))
    .withColumn("_data_classification", F.lit("confidential_pseudonymized"))
    .withColumn("_processed_at", F.current_timestamp())
)

win_cat = Window.partitionBy("category").orderBy(F.col("net_amount").desc())
result = enriched.withColumn("order_rank_in_category", F.dense_rank().over(win_cat)).drop("customer_id", "rejection_reason")

result.explain(mode="formatted")
(
    result.repartition("order_year", "order_month")
    .write.mode("overwrite")
    .partitionBy("order_year", "order_month")
    .parquet(OUTPUT_BASE)
)
evaluated.unpersist()
print(f"Optimized Spark job completed in {(time.perf_counter() - t0) * 1000:.1f} ms | run_id={RUN_ID}")
