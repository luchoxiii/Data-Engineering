# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Gold Aggregations — Business Marts & Delta OPTIMIZE Z-ORDER
# MAGIC Construye tablas analíticas en capa Gold y aplica optimización física en Delta Lake.

# COMMAND ----------
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog_name", "retail_lakehouse_dev")
catalog_name = dbutils.widgets.get("catalog_name").strip()
if not re.match(r"^[a-z][a-z0-9_]{1,62}$", catalog_name):
    raise ValueError(f"catalog_name inválido: {catalog_name}")

silver_table = f"{catalog_name}.silver.orders"
gold_daily_table = f"{catalog_name}.gold.daily_sales_summary"
gold_cat_table = f"{catalog_name}.gold.category_performance"

# COMMAND ----------
completed_df = spark.table(silver_table).filter(F.col("status") == "COMPLETED")

daily_summary = (
    completed_df.groupBy("order_date", "region")
    .agg(
        F.count("*").alias("total_orders"),
        F.sum("quantity").alias("total_units"),
        F.round(F.sum("net_amount"), 2).alias("net_revenue"),
        F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
    )
)

category_perf = (
    completed_df.groupBy("category", "channel")
    .agg(
        F.count("*").alias("total_orders"),
        F.sum("quantity").alias("total_units"),
        F.round(F.sum("net_amount"), 2).alias("net_revenue"),
        F.round(F.avg("discount_pct"), 2).alias("avg_discount_pct"),
    )
)

daily_summary.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_daily_table)
category_perf.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(gold_cat_table)

# Optimización física con Z-ORDER sobre columnas de filtro frecuente (ejecutado vía DeltaTable API)
from delta.tables import DeltaTable

DeltaTable.forName(spark, silver_table).optimize().executeZOrderBy("customer_id", "category")
DeltaTable.forName(spark, gold_daily_table).optimize().executeCompaction()
DeltaTable.forName(spark, gold_cat_table).optimize().executeCompaction()

print("Gold marts refreshed and Delta tables optimized.")
