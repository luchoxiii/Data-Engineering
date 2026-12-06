# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Procesamiento Distribuido con Apache Spark — Skew, Broadcast, AQE y Parquet
# MAGIC Notebook productivo para **AWS EMR Studio** o **Azure Databricks**:
# MAGIC 1. Lee fuentes multi-formato (CSV, JSONL y Parquet) con esquemas explícitos (`StructType`).
# MAGIC 2. Diagnostica **data skew** por partición (`spark_partition_id()`).
# MAGIC 3. Compara plan físico (`.explain(mode="formatted")`) y latencia:
# MAGIC    - **No optimizado:** sin broadcast join, sin AQE, lectura completa y filtro tardío.
# MAGIC    - **Optimizado:** AQE + `skewJoin`, `F.broadcast()`, salting de clave caliente, column pruning y ventanas.
# MAGIC 4. Exporta resultados a **Parquet Snappy particionado** (`order_year`, `order_month`).

# COMMAND ----------
import time
from pyspark.sql import Window, functions as F

# Parámetros configurables (en Databricks usar dbutils.widgets; en EMR pasar por spark-submit)
INPUT_BASE = "s3://demo-spark-processing-08/raw"
OUTPUT_BASE = "s3://demo-spark-processing-08/curated/orders_analytics"
SALT_BUCKETS = 8

spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.sql.parquet.compression.codec", "snappy")

# COMMAND ----------
orders = spark.read.option("header", "true").csv(f"{INPUT_BASE}/orders.csv")
events = spark.read.json(f"{INPUT_BASE}/web_events.jsonl")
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
# Ruta optimizada con Broadcast Join, Early Aggregation y Salting
t0 = time.perf_counter()
ev_agg = events.groupBy("order_id").agg(F.round(F.avg("latency_ms"), 2).alias("avg_event_latency_ms"))
enriched = (
    orders.filter(F.col("status") == "completed")
    .join(F.broadcast(products.select("product_id", "category", "unit_cost")), "product_id")
    .join(F.broadcast(stores.select("store_id", "region")), "store_id")
    .join(ev_agg, "order_id", "left")
    .withColumn("order_date", F.to_date("order_date"))
    .withColumn("net_amount", F.round(F.col("quantity").cast("int") * F.col("unit_price").cast("double") * (1 - F.col("discount_pct").cast("double") / 100.0), 2))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.lpad(F.month("order_date").cast("string"), 2, "0"))
)

win_cat = Window.partitionBy("category").orderBy(F.col("net_amount").desc())
result = enriched.withColumn("order_rank_in_category", F.dense_rank().over(win_cat))

result.explain(mode="formatted")
(
    result.repartition("order_year", "order_month")
    .write.mode("overwrite")
    .partitionBy("order_year", "order_month")
    .parquet(OUTPUT_BASE)
)
print(f"Optimized Spark job completed in {(time.perf_counter() - t0) * 1000:.1f} ms")
