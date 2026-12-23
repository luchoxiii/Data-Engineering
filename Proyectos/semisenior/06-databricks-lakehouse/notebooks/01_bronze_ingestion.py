# Databricks notebook source
# MAGIC %md
# MAGIC # 01. Capa Bronze — Ingesta Cruda Inmutable en Delta Lake (Unity Catalog Multi-Cloud)
# MAGIC Compatible con **Azure Databricks**, **AWS Databricks** y **GCP Databricks**
# MAGIC en modo **Unity Catalog Shared (`USER_ISOLATION`), Single-User y Serverless (DBR 15.4 LTS+)**:
# MAGIC - Usa `F.col("_metadata.file_path")` (100% compatible con Unity Catalog Shared).
# MAGIC - Normaliza esquemas cloud para Unity Catalog: `/Volumes/...`, `abfss://` (Azure), `s3://` (AWS — normaliza `s3a://` → `s3://`), `gs://` (GCP).
# MAGIC - Garantiza ingesta idempotente por archivo (`left_anti` en batch o Auto Loader `cloudFiles`).

# COMMAND ----------
import re
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

dbutils.widgets.text("catalog", "retail_lakehouse_dev", "Unity Catalog")
dbutils.widgets.text("bronze_schema", "bronze", "Esquema Bronze")
dbutils.widgets.text(
    "landing_path",
    "/Volumes/retail_lakehouse_dev/bronze/landing",
    "Ruta Landing (/Volumes/..., abfss://, s3:// o gs://)",
)
dbutils.widgets.text("batch_id", "manual_run", "ID de lote / ejecución")
dbutils.widgets.dropdown("ingestion_mode", "batch", ["batch", "autoloader"], "Modo de ingesta")
dbutils.widgets.text(
    "checkpoint_path",
    "/Volumes/retail_lakehouse_dev/bronze/checkpoints/orders_raw",
    "Checkpoint Auto Loader (si ingestion_mode=autoloader)",
)

UC_ID_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
ALLOWED_PREFIXES = ("/Volumes/", "abfss://", "s3://", "gs://")

CATALOG = dbutils.widgets.get("catalog").strip().lower()
BRONZE_SCHEMA = dbutils.widgets.get("bronze_schema").strip().lower()
RAW_LANDING_PATH = dbutils.widgets.get("landing_path").strip()
BATCH_ID = dbutils.widgets.get("batch_id").strip() or "manual_run"
INGESTION_MODE = dbutils.widgets.get("ingestion_mode").strip().lower()
CHECKPOINT_PATH = dbutils.widgets.get("checkpoint_path").strip()

if not UC_ID_RE.match(CATALOG) or not UC_ID_RE.match(BRONZE_SCHEMA):
    raise ValueError(f"Identificador Unity Catalog inválido: {CATALOG}.{BRONZE_SCHEMA}")

# En AWS Databricks Unity Catalog, las External Locations exigen `s3://` y rechazan `s3a://`
LANDING_PATH = "s3://" + RAW_LANDING_PATH[6:] if RAW_LANDING_PATH.startswith("s3a://") else RAW_LANDING_PATH
CHECKPOINT_PATH = "s3://" + CHECKPOINT_PATH[6:] if CHECKPOINT_PATH.startswith("s3a://") else CHECKPOINT_PATH
if INGESTION_MODE not in {"batch", "autoloader"}:
    raise ValueError(f"ingestion_mode inválido '{INGESTION_MODE}': debe ser 'batch' o 'autoloader'.")
if not LANDING_PATH.startswith(ALLOWED_PREFIXES) or ".." in LANDING_PATH.split("/"):
    raise ValueError(
        f"landing_path '{LANDING_PATH}' debe iniciar con alguno de {ALLOWED_PREFIXES} y sin '..' para Unity Catalog."
    )
if INGESTION_MODE == "autoloader" and (
    not CHECKPOINT_PATH.startswith(ALLOWED_PREFIXES) or ".." in CHECKPOINT_PATH.split("/")
):
    raise ValueError(
        f"checkpoint_path '{CHECKPOINT_PATH}' debe iniciar con alguno de {ALLOWED_PREFIXES} y sin '..' para Unity Catalog."
    )

BRONZE_TABLE = f"`{CATALOG}`.`{BRONZE_SCHEMA}`.`orders_raw`"

# COMMAND ----------
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{CATALOG}`.`{BRONZE_SCHEMA}`")

LANDING_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("customer_email", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("region", StringType(), True),
        StructField("quantity", StringType(), True),
        StructField("unit_price", StringType(), True),
        StructField("discount_pct", StringType(), True),
        StructField("status", StringType(), True),
    ]
)

if INGESTION_MODE == "autoloader":
    stream_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", f"{CHECKPOINT_PATH}/schema")
        .option("cloudFiles.allowOverwrites", "true")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(LANDING_SCHEMA)
        .load(LANDING_PATH)
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
        .withColumn("_file_size", F.col("_metadata.file_size"))
        .withColumn(
            "_file_fingerprint",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("_metadata.file_path"),
                    F.col("_metadata.file_modification_time").cast("string"),
                    F.col("_metadata.file_size").cast("string"),
                ),
                256,
            ),
        )
        .withColumn("_batch_id", F.lit(BATCH_ID))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    (
        stream_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/data")
        .option("mergeSchema", "false")
        .trigger(availableNow=True)
        .toTable(BRONZE_TABLE)
        .awaitTermination()
    )
else:
    raw_df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .schema(LANDING_SCHEMA)
        .load(LANDING_PATH)
    )

    bronze_df = (
        raw_df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_mod_time", F.col("_metadata.file_modification_time"))
        .withColumn("_file_size", F.col("_metadata.file_size"))
        .withColumn(
            "_file_fingerprint",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("_metadata.file_path"),
                    F.col("_metadata.file_modification_time").cast("string"),
                    F.col("_metadata.file_size").cast("string"),
                ),
                256,
            ),
        )
        .withColumn("_batch_id", F.lit(BATCH_ID))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    # Idempotencia por archivo + huella de contenido (path + modification_time + size):
    # omite archivos sin cambios pero sí ingesta archivos sobrescritos/modificados en el mismo path.
    if spark.catalog.tableExists(BRONZE_TABLE):
        already_ingested = (
            spark.table(BRONZE_TABLE)
            .select("_source_file", "_file_fingerprint")
            .distinct()
        )
        bronze_df = bronze_df.join(
            already_ingested,
            on=["_source_file", "_file_fingerprint"],
            how="left_anti",
        )

    (
        bronze_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "false")
        .saveAsTable(BRONZE_TABLE)
    )

spark.sql(
    f"""
    ALTER TABLE {BRONZE_TABLE}
    SET TBLPROPERTIES (
        'delta.enableChangeDataFeed' = 'true',
        'delta.logRetentionDuration' = 'interval 30 days',
        'delta.deletedFileRetentionDuration' = 'interval 7 days',
        'data_classification' = 'restricted_pii'
    )
    """
)
print(f"Bronze ingesta completada en {BRONZE_TABLE} | landing={LANDING_PATH} | batch_id={BATCH_ID} | mode={INGESTION_MODE}")
