"""Job distribuido productivo en Apache Spark / PySpark 3.5+ (AWS EMR / Azure Databricks / Containerfile.spark)."""

from __future__ import annotations

import time
from typing import Any

from .config import SparkPipelineConfig
from .data_generator import generate_multi_format_dataset
from .logger import get_logger

logger = get_logger(__name__)


def _build_spark_schemas() -> tuple[Any, Any, Any, Any]:
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    orders_schema = StructType(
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
    events_schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("latency_ms", DoubleType(), True),
            StructField("device", StringType(), True),
        ]
    )
    products_schema = StructType(
        [
            StructField("product_id", StringType(), False),
            StructField("product_name", StringType(), True),
            StructField("category", StringType(), True),
            StructField("unit_cost", DoubleType(), True),
            StructField("list_price", DoubleType(), True),
        ]
    )
    stores_schema = StructType(
        [
            StructField("store_id", StringType(), False),
            StructField("store_name", StringType(), True),
            StructField("region", StringType(), True),
            StructField("tier", StringType(), True),
        ]
    )
    return orders_schema, events_schema, products_schema, stores_schema


def run_pyspark_job(config: SparkPipelineConfig) -> dict[str, Any]:
    """Ejecuta el benchmark distribuido real en PySpark con AQE, Broadcast Join, Salting y Ventanas."""
    try:
        from pyspark.sql import SparkSession, Window, functions as F
    except ImportError as exc:
        raise RuntimeError(
            "EXECUTION_ENGINE='spark' requiere pyspark>=3.5 y JDK 11/17. "
            "Instalá `pip install -e .[spark]` o usá `Containerfile.spark` (Podman/Docker)."
        ) from exc

    paths = generate_multi_format_dataset(
        output_dir=config.input_data_dir,
        num_orders=config.dataset_rows,
        seed=config.dataset_seed,
        skew_hot_ratio=config.skew_hot_ratio,
    )

    spark = (
        SparkSession.builder.appName(config.cloud.spark_app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(config.num_partitions))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .getOrCreate()
    )

    try:
        orders_schema, events_schema, _prod_schema, _store_schema = _build_spark_schemas()

        raw_orders = (
            spark.read.option("header", "true")
            .schema(orders_schema)
            .csv(str(paths.orders_csv))
        )
        web_events = spark.read.schema(events_schema).json(str(paths.web_events_jsonl))
        products = spark.read.parquet(str(paths.products_parquet))
        stores = spark.read.parquet(str(paths.stores_parquet))

        clean_orders = (
            raw_orders.withColumn("order_id", F.upper(F.trim("order_id")))
            .withColumn("customer_id", F.upper(F.trim("customer_id")))
            .withColumn("product_id", F.upper(F.trim("product_id")))
            .withColumn("store_id", F.upper(F.trim("store_id")))
            .withColumn("channel", F.lower(F.trim("channel")))
            .withColumn("status", F.lower(F.trim("status")))
            .withColumn("order_date_parsed", F.to_date(F.trim("order_date"), "yyyy-MM-dd"))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
            .withColumn("discount_pct", F.col("discount_pct").cast("double"))
            .filter(
                F.col("order_id").isNotNull()
                & F.col("order_date_parsed").isNotNull()
                & (F.col("quantity") > 0)
                & (F.col("unit_price") > 0)
                & F.col("discount_pct").between(0.0, 100.0)
                & F.col("status").isin("completed", "cancelled")
            )
            .dropDuplicates(["order_id"])
        )

        # 1. Comparativa de agregación con Salting para mitigar data skew en customer_id
        t_skew_0 = time.perf_counter()
        skewed_agg = (
            clean_orders.repartition(config.num_partitions, "customer_id")
            .groupBy("customer_id")
            .agg(F.count("*").alias("orders_cnt"))
        )
        skewed_cnt = skewed_agg.count()
        skewed_ms = round((time.perf_counter() - t_skew_0) * 1000.0, 2)

        t_salt_0 = time.perf_counter()
        salted_agg = (
            clean_orders.withColumn(
                "salt_key",
                F.concat_ws("#", F.col("customer_id"), F.floor(F.rand(config.dataset_seed) * config.salt_buckets)),
            )
            .repartition(config.num_partitions, "salt_key")
            .groupBy("customer_id", "salt_key")
            .agg(F.count("*").alias("partial_cnt"))
            .groupBy("customer_id")
            .agg(F.sum("partial_cnt").alias("orders_cnt"))
        )
        salted_cnt = salted_agg.count()
        salted_ms = round((time.perf_counter() - t_salt_0) * 1000.0, 2)

        # 2. Pipeline optimizado: predicate pushdown + early aggregation + F.broadcast + Window functions
        t_opt_0 = time.perf_counter()
        ev_agg = web_events.groupBy("order_id").agg(F.round(F.avg("latency_ms"), 2).alias("avg_event_latency_ms"))
        prod_pruned = products.select("product_id", "category", "unit_cost")
        store_pruned = stores.select("store_id", "region")

        enriched = (
            clean_orders.filter(F.col("status") == "completed")
            .select(
                "order_id",
                "order_date_parsed",
                "customer_id",
                "product_id",
                "store_id",
                "channel",
                "quantity",
                "unit_price",
                "discount_pct",
            )
            .join(F.broadcast(prod_pruned), on="product_id", how="inner")
            .join(F.broadcast(store_pruned), on="store_id", how="inner")
            .join(ev_agg, on="order_id", how="left")
            .withColumn("avg_event_latency_ms", F.coalesce("avg_event_latency_ms", F.lit(0.0)))
            .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
            .withColumn("discount_amount", F.round(F.col("gross_amount") * (F.col("discount_pct") / 100.0), 2))
            .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
            .withColumn("gross_margin", F.round(F.col("net_amount") - (F.col("quantity") * F.col("unit_cost")), 2))
            .withColumn("order_year", F.year("order_date_parsed"))
            .withColumn("order_month", F.lpad(F.month("order_date_parsed").cast("string"), 2, "0"))
        )

        # Ventana 1: Rolling 7 días por región
        daily_reg = enriched.groupBy("region", "order_date_parsed").agg(F.sum("net_amount").alias("daily_rev"))
        win_7d = Window.partitionBy("region").orderBy("order_date_parsed").rowsBetween(-6, 0)
        daily_reg = daily_reg.withColumn(
            "region_7d_rolling_revenue", F.round(F.sum("daily_rev").over(win_7d), 2)
        ).select("region", "order_date_parsed", "region_7d_rolling_revenue")

        # Ventana 2: Ranking de productos por categoría
        prod_cat = enriched.groupBy("category", "product_id").agg(F.sum("net_amount").alias("prod_rev"))
        win_rank = Window.partitionBy("category").orderBy(F.col("prod_rev").desc())
        prod_cat = prod_cat.withColumn("category_product_rank", F.dense_rank().over(win_rank)).select(
            "category", "product_id", "category_product_rank"
        )

        final_df = (
            enriched.join(F.broadcast(daily_reg), on=["region", "order_date_parsed"], how="left")
            .join(F.broadcast(prod_cat), on=["category", "product_id"], how="left")
        )

        # Inspección del plan físico optimizado
        final_df.explain(mode="formatted")

        out_dir = str(config.output_parquet_dir / "orders_analytics_spark")
        (
            final_df.repartition("order_year", "order_month")
            .write.mode("overwrite")
            .partitionBy("order_year", "order_month")
            .parquet(out_dir)
        )
        opt_ms = round((time.perf_counter() - t_opt_0) * 1000.0, 2)

        return {
            "engine": "spark",
            "skewed_customers_count": skewed_cnt,
            "salted_customers_count": salted_cnt,
            "skewed_agg_ms": skewed_ms,
            "salted_agg_ms": salted_ms,
            "optimized_pipeline_ms": opt_ms,
            "output_path": out_dir,
        }
    finally:
        spark.stop()
