# Databricks notebook source
# MAGIC %md
# MAGIC # 02. Capa Silver — Limpieza ANSI-Safe, Hash PII, Cuarentena Idempotente y SQL MERGE
# MAGIC 100% compatible con **Azure Databricks**, **AWS Databricks** y **GCP Databricks** en
# MAGIC **Unity Catalog Shared (`USER_ISOLATION`), Single-User y Serverless (DBR 15.4 LTS+)**:
# MAGIC - Usa `try_cast` y `try_to_date` (evita fallos `CAST_INVALID_INPUT` en ANSI Mode).
# MAGIC - Verifica que el job ejecute con permisos `etl_service_principals`/`privacy_officer` para no hashear emails ya enmascarados (`***@...`).
# MAGIC - Usa SQL nativo `MERGE INTO` y `OPTIMIZE ... ZORDER BY` (compatible con UC Shared y Serverless).

# COMMAND ----------
import re
from pyspark.sql import Window, functions as F

dbutils.widgets.text("catalog", "retail_lakehouse_dev", "Unity Catalog")
dbutils.widgets.text("bronze_schema", "bronze", "Esquema Bronze")
dbutils.widgets.text("silver_schema", "silver", "Esquema Silver")
dbutils.widgets.text("batch_id", "", "ID de lote opcional (vacío = incremental completo)")

UC_ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
CATALOG = dbutils.widgets.get("catalog").strip().lower()
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema").strip().lower()
SILVER_SCHEMA = dbutils.widgets.get("silver_schema").strip().lower()
BATCH_ID = dbutils.widgets.get("batch_id").strip()

if not all(UC_ID_RE.match(x) for x in (CATALOG, BRONZE_SCHEMA, SILVER_SCHEMA)):
    raise ValueError("Identificadores de Unity Catalog inválidos.")

BRONZE_TABLE = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.`orders_raw`"
SILVER_TABLE = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`orders`"
QUARANTINE_TABLE = f"`{CATALOG}`.`{SILVER_SCHEMA}`.`orders_quarantine`"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{SILVER_SCHEMA}`")

# COMMAND ----------
bronze_df = spark.table(BRONZE_TABLE)
if BATCH_ID:
    bronze_df = bronze_df.filter(F.col("_batch_id") == F.lit(BATCH_ID))

# Guardia crítica de gobernanza: si el principal que ejecuta el job NO pertenece a
# `etl_service_principals` ni `privacy_officer`, Unity Catalog devuelve `***@dominio`.
# Abortar antes de corromper `customer_email_hash` con hashes colisionados.
masked_sample = (
    bronze_df.filter(F.trim(F.col("customer_email")).startswith("***@")).limit(1).collect()
)
if masked_sample:
    raise PermissionError(
        "Se detectaron correos enmascarados (`***@...`) al leer Bronze. "
        "Ejecutá el job con un Service Principal miembro de `etl_service_principals` "
        "para calcular hashes SHA-256 reales sin colisiones."
    )

# Normalización y casteos seguros para Databricks ANSI Mode (DBR 15+ / Serverless)
parsed = (
    bronze_df.withColumn("order_id_clean", F.upper(F.trim(F.col("order_id"))))
    .withColumn("order_date_clean", F.expr("try_to_date(trim(order_date), 'yyyy-MM-dd')"))
    .withColumn("customer_id_clean", F.upper(F.trim(F.col("customer_id"))))
    .withColumn("customer_email_clean", F.lower(F.trim(F.col("customer_email"))))
    .withColumn("product_id_clean", F.upper(F.trim(F.col("product_id"))))
    .withColumn("category_clean", F.lower(F.trim(F.col("category"))))
    .withColumn("channel_clean", F.lower(F.trim(F.col("channel"))))
    .withColumn("region_clean", F.trim(F.col("region")))
    .withColumn("quantity_clean", F.expr("try_cast(trim(quantity) as int)"))
    .withColumn("unit_price_clean", F.expr("try_cast(trim(unit_price) as decimal(12,2))"))
    .withColumn(
        "discount_pct_clean",
        F.expr("try_cast(coalesce(nullif(trim(discount_pct), ''), '0') as decimal(5,2))"),
    )
    .withColumn("status_clean", F.upper(F.trim(F.col("status"))))
)

reasons_array = F.array_compact(
    F.array(
        F.when(F.col("order_id_clean").isNull() | (F.col("order_id_clean") == ""), F.lit("missing_order_id")),
        F.when(F.col("order_date_clean").isNull(), F.lit("invalid_order_date")),
        F.when(F.col("customer_id_clean").isNull() | (F.col("customer_id_clean") == ""), F.lit("missing_customer_id")),
        F.when(
            F.col("customer_email_clean").isNull() | ~F.col("customer_email_clean").contains("@"),
            F.lit("invalid_customer_email"),
        ),
        F.when(F.col("product_id_clean").isNull() | (F.col("product_id_clean") == ""), F.lit("missing_product_id")),
        F.when(F.col("category_clean").isNull() | (F.col("category_clean") == ""), F.lit("missing_category")),
        F.when(F.col("channel_clean").isNull() | (F.col("channel_clean") == ""), F.lit("missing_channel")),
        F.when(F.col("region_clean").isNull() | (F.col("region_clean") == ""), F.lit("missing_region")),
        F.when(F.col("quantity_clean").isNull() | (F.col("quantity_clean") <= 0), F.lit("invalid_quantity")),
        F.when(F.col("unit_price_clean").isNull() | (F.col("unit_price_clean") <= 0), F.lit("invalid_unit_price")),
        F.when(
            F.col("discount_pct_clean").isNull() | ~F.col("discount_pct_clean").between(0, 100),
            F.lit("invalid_discount_pct"),
        ),
        F.when(
            F.col("status_clean").isNull() | ~F.col("status_clean").isin("COMPLETED", "CANCELLED"),
            F.lit("invalid_status"),
        ),
    )
)

evaluated = parsed.withColumn("rejection_reason", F.concat_ws("; ", reasons_array))

# Cuarentena idempotente sin PII en claro (email enmascarado con prefijo de hash)
quarantine_df = (
    evaluated.filter(F.col("rejection_reason") != "")
    .select(
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("order_id"), F.lit("")),
                F.coalesce(F.col("_source_file"), F.lit("")),
                F.coalesce(F.col("rejection_reason"), F.lit("")),
            ),
            256,
        ).alias("_quarantine_key"),
        F.col("order_id"),
        F.col("order_date"),
        F.col("customer_id"),
        F.when(
            F.col("customer_email_clean").isNotNull() & (F.col("customer_email_clean") != ""),
            F.concat(F.substring(F.sha2(F.col("customer_email_clean"), 256), 1, 12), F.lit("...")),
        ).alias("customer_email_masked"),
        F.col("product_id"),
        F.col("category"),
        F.col("channel"),
        F.col("region"),
        F.col("quantity"),
        F.col("unit_price"),
        F.col("discount_pct"),
        F.col("status"),
        F.col("rejection_reason"),
        F.col("_source_file"),
        F.col("_batch_id"),
        F.current_timestamp().alias("_quarantined_at"),
    )
    .dropDuplicates(["_quarantine_key"])
)

if spark.catalog.tableExists(QUARANTINE_TABLE):
    quarantine_df.createOrReplaceTempView("_tmp_silver_quarantine_updates")
    spark.sql(
        f"""
        MERGE INTO {QUARANTINE_TABLE} AS t
        USING _tmp_silver_quarantine_updates AS s
        ON t._quarantine_key = s._quarantine_key
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
else:
    quarantine_df.write.format("delta").mode("overwrite").saveAsTable(QUARANTINE_TABLE)

# Deduplicación determinística por recencia del evento e ingesta, con desempate estable completo
window_spec = Window.partitionBy("order_id_clean").orderBy(
    F.col("order_date_clean").desc(),
    F.col("_ingested_at").desc(),
    F.col("_source_file").desc(),
    F.col("_batch_id").desc(),
    F.sha2(
        F.concat_ws(
            "|",
            F.coalesce(F.col("status_clean"), F.lit("")),
            F.coalesce(F.col("quantity_clean").cast("string"), F.lit("")),
            F.coalesce(F.col("unit_price_clean").cast("string"), F.lit("")),
            F.coalesce(F.col("discount_pct_clean").cast("string"), F.lit("")),
        ),
        256,
    ).desc(),
)

silver_updates = (
    evaluated.filter(F.col("rejection_reason") == "")
    .withColumn("_rn", F.row_number().over(window_spec))
    .filter(F.col("_rn") == 1)
    .select(
        F.col("order_id_clean").alias("order_id"),
        F.col("order_date_clean").alias("order_date"),
        F.year("order_date_clean").alias("order_year"),
        F.month("order_date_clean").alias("order_month"),
        F.col("customer_id_clean").alias("customer_id"),
        F.sha2(F.col("customer_email_clean"), 256).alias("customer_email_hash"),
        F.col("product_id_clean").alias("product_id"),
        F.col("category_clean").alias("category"),
        F.col("channel_clean").alias("channel"),
        F.col("region_clean").alias("region"),
        F.col("quantity_clean").alias("quantity"),
        F.col("unit_price_clean").alias("unit_price"),
        F.col("discount_pct_clean").alias("discount_pct"),
        F.round(F.col("quantity_clean") * F.col("unit_price_clean"), 2).cast("decimal(14,2)").alias("gross_amount"),
        F.round(
            (F.col("quantity_clean") * F.col("unit_price_clean"))
            * (F.lit(1) - F.col("discount_pct_clean") / F.lit(100)),
            2,
        )
        .cast("decimal(14,2)")
        .alias("net_amount"),
        F.col("status_clean").alias("status"),
        F.col("_source_file"),
        F.col("_ingested_at"),
        F.current_timestamp().alias("_processed_at"),
    )
)

# COMMAND ----------
# Delta Lake SQL ACID MERGE (protege contra sobrescritura por eventos más antiguos)
if spark.catalog.tableExists(SILVER_TABLE):
    silver_updates.createOrReplaceTempView("_tmp_silver_orders_updates")
    spark.sql(
        f"""
        MERGE INTO {SILVER_TABLE} AS t
        USING _tmp_silver_orders_updates AS s
        ON t.order_id = s.order_id
        WHEN MATCHED AND (
            s.order_date > t.order_date
            OR (s.order_date = t.order_date AND s._ingested_at >= t._ingested_at)
        ) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )
else:
    (
        silver_updates.write.format("delta")
        .partitionBy("order_year", "order_month")
        .mode("overwrite")
        .saveAsTable(SILVER_TABLE)
    )

spark.sql(
    f"""
    ALTER TABLE {SILVER_TABLE}
    SET TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true',
        'delta.logRetentionDuration' = 'interval 30 days',
        'delta.deletedFileRetentionDuration' = 'interval 7 days',
        'data_classification' = 'confidential_pseudonymized'
    )
    """
)

# Optimización física con SQL nativo OPTIMIZE ZORDER BY (100% compatible con UC Shared y Serverless)
spark.sql(f"OPTIMIZE {SILVER_TABLE} ZORDER BY (customer_id, category)")
print(f"Silver SQL ACID MERGE + Z-ORDER + cuarentena idempotente completados en {SILVER_TABLE}")
