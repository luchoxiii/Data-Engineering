# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Bronze Ingestion — ADLS Gen2 → Delta Lake (Unity Catalog)
# MAGIC Ingesta cruda e inmutable en capa Bronze agregando metadatos de trazabilidad (`_ingested_at`, `_source_file`).

# COMMAND ----------
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "retail_lakehouse_dev")
dbutils.widgets.text("landing_path", "abfss://datalake@stretaildev01.dfs.core.windows.net/landing/orders")

catalog_name = dbutils.widgets.get("catalog_name").strip()
landing_path = dbutils.widgets.get("landing_path").strip()

# Validación estricta de identificadores (OWASP A03)
if not re.match(r"^[a-z][a-z0-9_]{1,62}$", catalog_name):
    raise ValueError(f"catalog_name inválido: {catalog_name}")
if not landing_path.startswith("abfss://") or ".." in landing_path:
    raise ValueError(f"landing_path inválido o inseguro: {landing_path}")

target_table = f"{catalog_name}.bronze.orders_raw"

# COMMAND ----------
bronze_df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(landing_path)
    .withColumn("_ingested_at", F.current_timestamp())
    .withColumn("_source_file", F.input_file_name())
)

(
    bronze_df.write.format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(target_table)
)

print(f"Bronze ingestion completed -> {target_table} ({bronze_df.count()} rows)")
