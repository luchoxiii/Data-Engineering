# Databricks notebook source
# MAGIC %md
# MAGIC # 03. Capa Gold — Agregaciones Analíticas, Gobernanza Delta y Mantenimiento Seguro
# MAGIC Construye las tablas canónicas `gold.daily_sales_summary` y `gold.category_performance`
# MAGIC (alineadas 1:1 con `sql/02_gold_analytics_queries.sql` y el motor local `src/lakehouse/gold.py`),
# MAGIC libres de PII y 100% compatibles con **Unity Catalog Shared (`USER_ISOLATION`) y Serverless**
# MAGIC en **Azure Databricks, AWS Databricks y GCP Databricks**.

# COMMAND ----------
import re
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "retail_lakehouse_dev", "Unity Catalog")
dbutils.widgets.text("silver_schema", "silver", "Esquema Silver")
dbutils.widgets.text("gold_schema", "gold", "Esquema Gold")

UC_ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
CATALOG = dbutils.widgets.get("catalog").strip().lower()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema").strip().lower()
GOLD_SCHEMA = dbutils.widgets.get("gold_schema").strip().lower()

if not all(UC_ID_RE.match(x) for x in (CATALOG, SILVER_SCHEMA, GOLD_SCHEMA)):
    raise ValueError("Identificadores de Unity Catalog inválidos.")

SILVER_TABLE = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`orders`"
GOLD_DAILY = f"`{CATALOG}`.`{GOLD_SCHEMA}`.`daily_sales_summary`"
GOLD_CATEGORY = f"`{CATALOG}`.`{GOLD_SCHEMA}`.`category_performance`"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{GOLD_SCHEMA}`")

# COMMAND ----------
completed_df = spark.table(SILVER_TABLE).filter(F.col("status") == "COMPLETED")

daily_sales_summary = (
    completed_df.groupBy("order_date", "region")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").cast("bigint").alias("total_units"),
        F.round(F.sum("net_amount"), 2).cast("decimal(16,2)").alias("net_revenue"),
        F.round(F.avg("net_amount"), 2).cast("decimal(14,2)").alias("avg_order_value"),
    )
    .withColumn("_gold_updated_at", F.current_timestamp())
)

category_performance = (
    completed_df.groupBy("category", "channel")
    .agg(
        F.countDistinct("order_id").alias("total_orders"),
        F.sum("quantity").cast("bigint").alias("total_units"),
        F.round(F.sum("net_amount"), 2).cast("decimal(16,2)").alias("net_revenue"),
        F.round(F.avg("discount_pct"), 2).cast("decimal(6,2)").alias("avg_discount_pct"),
    )
    .withColumn("_gold_updated_at", F.current_timestamp())
)

(
    daily_sales_summary.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_DAILY)
)
(
    category_performance.write.format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(GOLD_CATEGORY)
)

for tbl in (GOLD_DAILY, GOLD_CATEGORY):
    spark.sql(
        f"""
        ALTER TABLE {tbl}
        SET TBLPROPERTIES (
            'delta.enableChangeDataFeed' = 'true',
            'delta.logRetentionDuration' = 'interval 30 days',
            'delta.deletedFileRetentionDuration' = 'interval 7 days',
            'data_classification' = 'internal_analytics'
        )
        """
    )

# Compactación y mantenimiento seguro usando SQL nativo (compatible con UC Shared y Serverless)
spark.sql(f"OPTIMIZE {GOLD_DAILY} ZORDER BY (order_date, region)")
spark.sql(f"OPTIMIZE {GOLD_CATEGORY} ZORDER BY (category, channel)")
spark.sql(f"VACUUM {GOLD_DAILY} RETAIN 168 HOURS")
spark.sql(f"VACUUM {GOLD_CATEGORY} RETAIN 168 HOURS")
print(f"Tablas Gold actualizadas, etiquetadas y optimizadas: {GOLD_DAILY}, {GOLD_CATEGORY}")
