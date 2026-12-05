# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Silver Cleaning — Quality Rules, PII Hashing & ACID Delta MERGE
# MAGIC Limpia, valida, enmascara PII (SHA-256), envía filas inválidas a cuarentena y aplica `MERGE` idempotente sobre `silver.orders`.

# COMMAND ----------
import re
from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

dbutils.widgets.text("catalog_name", "retail_lakehouse_dev")
catalog_name = dbutils.widgets.get("catalog_name").strip()
if not re.match(r"^[a-z][a-z0-9_]{1,62}$", catalog_name):
    raise ValueError(f"catalog_name inválido: {catalog_name}")

bronze_table = f"{catalog_name}.bronze.orders_raw"
silver_table = f"{catalog_name}.silver.orders"
quarantine_table = f"{catalog_name}.silver.orders_quarantine"

# COMMAND ----------
raw_df = spark.table(bronze_table)

parsed_df = (
    raw_df
    .withColumn("order_id", F.upper(F.trim(F.col("order_id"))))
    .withColumn("customer_id", F.upper(F.trim(F.col("customer_id"))))
    .withColumn("customer_email_hash", F.sha2(F.lower(F.trim(F.col("customer_email"))), 256))
    .withColumn("product_id", F.upper(F.trim(F.col("product_id"))))
    .withColumn("category", F.lower(F.trim(F.col("category"))))
    .withColumn("channel", F.lower(F.trim(F.col("channel"))))
    .withColumn("region", F.trim(F.col("region")))
    .withColumn("status", F.upper(F.trim(F.col("status"))))
    .withColumn("order_date_parsed", F.to_date(F.trim(F.col("order_date")), "yyyy-MM-dd"))
    .withColumn("qty_int", F.col("quantity").cast("int"))
    .withColumn("price_dec", F.col("unit_price").cast("decimal(12,2)"))
    .withColumn(
        "disc_dec",
        F.when(
            F.col("discount_pct").isNull() | (F.trim(F.col("discount_pct")) == ""),
            F.lit(0.0).cast("decimal(5,2)"),
        ).otherwise(F.col("discount_pct").cast("decimal(5,2)")),
    )
)

is_valid = F.coalesce(
    F.col("order_id").isNotNull() & (F.col("order_id") != "")
    & F.col("customer_id").isNotNull() & (F.col("customer_id") != "")
    & F.col("order_date_parsed").isNotNull()
    & (F.col("qty_int") > 0)
    & (F.col("price_dec") > 0)
    & F.col("disc_dec").isNotNull()
    & (F.col("disc_dec").between(0, 100))
    & (F.col("status").isin("COMPLETED", "CANCELLED")),
    F.lit(False),
)

quarantine_df = parsed_df.filter(~is_valid).drop("customer_email")
quarantine_df.write.format("delta").mode("append").saveAsTable(quarantine_table)

window_dedup = Window.partitionBy("order_id").orderBy(F.col("_ingested_at").desc())
clean_df = (
    parsed_df.filter(is_valid)
    .withColumn("_rn", F.row_number().over(window_dedup))
    .filter(F.col("_rn") == 1)
    .drop("_rn", "customer_email")
    .withColumn("order_date", F.col("order_date_parsed"))
    .withColumn("order_year", F.year("order_date"))
    .withColumn("order_month", F.month("order_date"))
    .withColumn("quantity", F.col("qty_int"))
    .withColumn("unit_price", F.col("price_dec"))
    .withColumn("discount_pct", F.col("disc_dec"))
    .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    .withColumn("net_amount", F.round(F.col("gross_amount") * (1 - F.col("discount_pct") / 100.0), 2))
    .select(
        "order_id", "order_date", "order_year", "order_month",
        "customer_id", "customer_email_hash", "product_id", "category",
        "channel", "region", "quantity", "unit_price", "discount_pct",
        "gross_amount", "net_amount", "status", "_source_file", "_ingested_at",
    )
)

# COMMAND ----------
if not spark.catalog.tableExists(silver_table):
    (
        clean_df.write.format("delta")
        .partitionBy("order_year", "order_month")
        .saveAsTable(silver_table)
    )
else:
    delta_target = DeltaTable.forName(spark, silver_table)
    (
        delta_target.alias("tgt")
        .merge(clean_df.alias("src"), "tgt.order_id = src.order_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

print(f"Silver ACID MERGE completed -> {silver_table}")
