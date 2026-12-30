"""Job distribuido productivo en Apache Spark / PySpark 3.5+ (Local / AWS EMR / Azure Databricks / GCP Dataproc).

Ejecutable tanto como módulo Python (`run_pyspark_job(config)`) como script standalone
vía `spark-submit s3://.../jobs/spark_job.py --input-base s3a://... --output-base s3a://...`.
Incluye:
- Configuración segura para Windows/contenedores (`PYSPARK_PYTHON=sys.executable`, `127.0.0.1`, JDK 17/21 `--add-opens`).
- Persistencia explícita (`StorageLevel.MEMORY_AND_DISK`) para evitar re-escaneos 3x del origen.
- Escritura Parquet optimizada (Snappy/ZSTD/GZIP, `outputTimestampType=TIMESTAMP_MICROS`, `maxRecordsPerFile`,
  particionamiento dinámico Hive y cuarentena Parquet con `rejection_reason` + `customer_id_sha256`).
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

if __package__:
    from .config import SparkPipelineConfig
    from .data_generator import generate_multi_format_dataset
    from .logger import get_logger

    logger = get_logger(__name__)
else:  # pragma: no cover - ejecución directa vía spark-submit en EMR / Dataproc / Databricks
    SparkPipelineConfig = Any  # type: ignore[misc,assignment]
    generate_multi_format_dataset = None  # type: ignore[assignment]
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    logger = logging.getLogger("spark_job_standalone")

VALID_CODECS = frozenset({"snappy", "zstd", "gzip"})
VALID_CHANNELS = ("web", "mobile", "marketplace", "store")
JAVA_VERSION_RE = re.compile(r'version\s+"(\d+)(?:\.(\d+))?')


def _parse_java_major(version_output: str) -> int | None:
    """Extrae la versión mayor de JDK (soporta formato clásico 1.8 y moderno 11/17/21)."""
    match = JAVA_VERSION_RE.search(version_output)
    if not match:
        return None
    major = int(match.group(1))
    if major == 1 and match.group(2):
        return int(match.group(2))
    return major


def _preflight_spark_runtime(*, local_mode: bool) -> None:
    """Valida JDK>=11 y advierte sobre HADOOP_HOME en Windows antes de levantar la JVM de PySpark."""
    java_bin = shutil.which("java")
    if not java_bin and os.environ.get("JAVA_HOME"):
        cand = Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if os.name == "nt" else "java")
        if cand.exists():
            java_bin = str(cand)
    if not java_bin:
        raise RuntimeError(
            "No se encontró Java (JDK 11/17) en PATH ni en JAVA_HOME. "
            "PySpark 3.5+ requiere JDK 11 o 17, o ejecutá vía `Containerfile.spark` (Docker/Podman)."
        )
    try:
        proc = subprocess.run([java_bin, "-version"], capture_output=True, text=True, timeout=10)
        ver_text = f"{proc.stdout}\n{proc.stderr}"
    except (OSError, subprocess.SubprocessError) as exc:
        raise RuntimeError(f"No se pudo consultar la versión de Java ('{java_bin}'): {exc}") from exc

    major = _parse_java_major(ver_text)
    if major is not None and major < 11:
        raise RuntimeError(
            f"Se detectó Java {major}, pero PySpark 3.5+ requiere JDK 11 o JDK 17 (ideal: Temurin 17). "
            "Actualizá JAVA_HOME a JDK 17, usá `Containerfile.spark` (Docker/Podman) o corré `--engine local`."
        )
    if local_mode and os.name == "nt" and not os.environ.get("HADOOP_HOME"):
        logger.warning(
            "Windows detectado sin HADOOP_HOME (winutils.exe/hadoop.dll): la escritura Parquet local en "
            "PySpark puede fallar con NativeIO$Windows.access0. Recomendado: usar `Containerfile.spark` "
            "en Docker/Podman o configurar HADOOP_HOME."
        )


def _build_spark_schemas() -> tuple[Any, Any, Any, Any]:
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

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


def _is_cloud_uri(path: str) -> bool:
    return path.startswith(("s3://", "s3a://", "abfss://", "gs://", "/Volumes/"))


def _execute_spark_pipeline(
    *,
    orders_path: str,
    events_path: str,
    products_path: str,
    stores_path: str,
    output_dir: str,
    quarantine_dir: str,
    app_name: str,
    num_partitions: int,
    salt_buckets: int,
    dataset_seed: int,
    run_id: str,
    parquet_codec: str = "snappy",
    local_mode: bool = False,
) -> dict[str, Any]:
    """Ejecuta limpieza ANSI-safe, persistencia en memoria/disco, Salting, Broadcast Join y Parquet gobernado."""
    codec = parquet_codec.strip().lower()
    if codec not in VALID_CODECS:
        raise ValueError(f"parquet_codec inválido: '{parquet_codec}'. Permitidos: {sorted(VALID_CODECS)}")

    try:
        from pyspark import StorageLevel
        from pyspark.sql import SparkSession, Window, functions as F
    except ImportError as exc:
        raise RuntimeError(
            "EXECUTION_ENGINE='spark' requiere pyspark>=3.5 y JDK 11/17. "
            "Instalá `pip install -e .[spark]` o usá `Containerfile.spark` (Podman/Docker)."
        ) from exc

    _preflight_spark_runtime(local_mode=local_mode or not _is_cloud_uri(orders_path))

    # Evita crash en Windows/contenedores donde `python3` no coincide con el venv actual
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.shuffle.partitions", str(num_partitions))
        .config("spark.sql.parquet.compression.codec", codec)
        .config("spark.sql.parquet.writeLegacyFormat", "false")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.files.maxRecordsPerFile", "250000")
    )
    if local_mode or not _is_cloud_uri(orders_path):
        builder = (
            builder.master("local[*]")
            .config("spark.driver.bindAddress", "127.0.0.1")
            .config("spark.driver.host", "127.0.0.1")
            .config("spark.ui.enabled", "false")
            .config(
                "spark.driver.extraJavaOptions",
                "-XX:+IgnoreUnrecognizedVMOptions "
                "--add-opens=java.base/java.nio=ALL-UNNAMED "
                "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED "
                "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED "
                "--add-opens=java.base/java.util=ALL-UNNAMED",
            )
        )

    spark = builder.getOrCreate()
    evaluated_df = None
    clean_orders = None

    try:
        orders_schema, events_schema, _prod_schema, _store_schema = _build_spark_schemas()

        # Si existe entrada columnar Parquet (`orders.parquet`), leerla directamente para máximo rendimiento;
        # de lo contrario leer `orders.csv` con StructType explícito.
        if orders_path.endswith(".parquet"):
            raw_orders = spark.read.parquet(orders_path)
        else:
            raw_orders = (
                spark.read.option("header", "true")
                .option("mode", "PERMISSIVE")
                .schema(orders_schema)
                .csv(orders_path)
            )
        web_events = spark.read.option("mode", "PERMISSIVE").schema(events_schema).json(events_path)
        products = spark.read.parquet(products_path)
        stores = spark.read.parquet(stores_path)

        # Casteos seguros para Spark 3.5+ / Databricks 15+ ANSI Mode (evitan CAST_INVALID_INPUT)
        # unit_price se cuantiza (DECIMAL HALF_UP a 2 decimales) ANTES de validar > 0.00 para
        # enviar a cuarentena precios sub-centavo (p. ej. 0.00001 -> 0.00).
        pos_inf = float("inf")
        neg_inf = float("-inf")
        parsed = (
            raw_orders.withColumn("order_id", F.upper(F.trim(F.col("order_id").cast("string"))))
            .withColumn("customer_id", F.upper(F.trim(F.col("customer_id").cast("string"))))
            .withColumn("product_id", F.upper(F.trim(F.col("product_id").cast("string"))))
            .withColumn("store_id", F.upper(F.trim(F.col("store_id").cast("string"))))
            .withColumn("channel", F.lower(F.trim(F.col("channel").cast("string"))))
            .withColumn("status", F.lower(F.trim(F.col("status").cast("string"))))
            .withColumn(
                "order_date_parsed",
                F.when(
                    F.trim(F.col("order_date").cast("string")).rlike(r"^\d{4}-\d{2}-\d{2}$"),
                    F.expr("try_cast(trim(cast(order_date as string)) as date)"),
                ),
            )
            .withColumn("quantity", F.expr("try_cast(trim(cast(quantity as string)) as int)"))
            .withColumn(
                "_unit_price_raw",
                F.expr("try_cast(trim(cast(unit_price as string)) as double)"),
            )
            .withColumn(
                "unit_price",
                F.when(
                    F.col("_unit_price_raw").isNotNull()
                    & ~F.isnan("_unit_price_raw")
                    & ~F.col("_unit_price_raw").isin(pos_inf, neg_inf),
                    F.round(
                        F.coalesce(
                            F.expr("try_cast(trim(cast(unit_price as string)) as decimal(38, 10))"),
                            F.col("_unit_price_raw").cast("decimal(38, 10)"),
                        ),
                        2,
                    ).cast("double"),
                ),
            )
            .drop("_unit_price_raw")
            .withColumn(
                "discount_pct",
                F.expr("try_cast(coalesce(nullif(trim(cast(discount_pct as string)), ''), '0') as double)"),
            )
        )

        reasons = F.array_compact(
            F.array(
                F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
                F.when(F.col("customer_id").isNull() | (F.col("customer_id") == ""), F.lit("missing_customer_id")),
                F.when(F.col("order_date_parsed").isNull(), F.lit("invalid_order_date")),
                F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("invalid_quantity")),
                F.when(
                    F.col("unit_price").isNull()
                    | F.isnan("unit_price")
                    | F.col("unit_price").isin(pos_inf, neg_inf)
                    | (F.col("unit_price") <= 0),
                    F.lit("invalid_unit_price"),
                ),
                F.when(
                    F.col("discount_pct").isNull()
                    | F.isnan("discount_pct")
                    | F.col("discount_pct").isin(pos_inf, neg_inf)
                    | ~F.col("discount_pct").between(0.0, 100.0),
                    F.lit("invalid_discount_pct"),
                ),
                F.when(F.col("channel").isNull() | ~F.col("channel").isin(*VALID_CHANNELS), F.lit("invalid_channel")),
                F.when(F.col("status").isNull() | ~F.col("status").isin("completed", "cancelled"), F.lit("invalid_status")),
            )
        )
        # Persistir una sola vez evita re-escanear y re-parsear el archivo origen múltiples veces
        evaluated_df = parsed.withColumn("rejection_reason", F.concat_ws("; ", reasons)).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        quarantine_df = evaluated_df.filter(F.col("rejection_reason") != "").select(
            "order_id",
            "order_date",
            F.sha2(F.coalesce(F.col("customer_id"), F.lit("")), 256).alias("customer_id_sha256"),
            "product_id",
            "store_id",
            "channel",
            "status",
            "rejection_reason",
            F.lit(run_id).alias("_run_id"),
            F.current_timestamp().alias("_quarantined_at"),
        )
        quarantine_count = quarantine_df.count()
        quarantine_out = f"{quarantine_dir.rstrip('/')}/run_id={run_id}"
        if quarantine_count > 0:
            quarantine_df.write.mode("overwrite").option("compression", codec).parquet(quarantine_out)

        # Deduplicación determinista: selecciona explícitamente la versión más reciente por order_id
        dedup_order_cols = [F.col("order_date_parsed").desc()]
        if "updated_at" in evaluated_df.columns:
            dedup_order_cols.insert(
                0,
                F.expr("try_cast(trim(cast(updated_at as string)) as timestamp)").desc_nulls_last(),
            )
        dedup_order_cols.extend(
            [
                F.col("status").desc(),
                F.col("quantity").desc(),
                F.col("unit_price").desc(),
                F.col("discount_pct").desc(),
                F.col("customer_id").desc(),
            ]
        )
        dedup_win = Window.partitionBy("order_id").orderBy(*dedup_order_cols)
        clean_orders = (
            evaluated_df.filter(F.col("rejection_reason") == "")
            .drop("rejection_reason")
            .withColumn("_dedup_rn", F.row_number().over(dedup_win))
            .filter(F.col("_dedup_rn") == 1)
            .drop("_dedup_rn")
            .withColumn("customer_id_sha256", F.sha2(F.col("customer_id"), 256))
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        valid_count = clean_orders.count()

        # 1. Comparativa de agregación con Salting para mitigar data skew en customer_id
        t_skew_0 = time.perf_counter()
        skewed_agg = (
            clean_orders.repartition(num_partitions, "customer_id")
            .groupBy("customer_id")
            .agg(F.count("*").alias("orders_cnt"))
        )
        skewed_cnt = skewed_agg.count()
        skewed_ms = round((time.perf_counter() - t_skew_0) * 1000.0, 2)

        t_salt_0 = time.perf_counter()
        salted_agg = (
            clean_orders.withColumn(
                "salt_key",
                F.concat_ws("#", F.col("customer_id"), F.floor(F.rand(dataset_seed) * salt_buckets)),
            )
            .repartition(num_partitions, "salt_key")
            .groupBy("customer_id", "salt_key")
            .agg(F.count("*").alias("partial_cnt"))
            .groupBy("customer_id")
            .agg(F.sum("partial_cnt").alias("orders_cnt"))
        )
        salted_cnt = salted_agg.count()
        salted_ms = round((time.perf_counter() - t_salt_0) * 1000.0, 2)

        # 2. Pipeline optimizado: predicate pushdown + early aggregation + F.broadcast + Window functions
        t_opt_0 = time.perf_counter()
        ev_agg = (
            web_events.withColumn("order_id", F.upper(F.trim(F.col("order_id").cast("string"))))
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
        prod_pruned = products.select("product_id", "category", "unit_cost")
        store_pruned = stores.select("store_id", "region")

        enriched = (
            clean_orders.filter(F.col("status") == "completed")
            .select(
                "order_id",
                F.col("order_date_parsed").alias("order_date"),
                "customer_id_sha256",
                "product_id",
                "store_id",
                "channel",
                "quantity",
                "unit_price",
                "discount_pct",
            )
            .join(F.broadcast(prod_pruned), on="product_id", how="left")
            .join(F.broadcast(store_pruned), on="store_id", how="left")
            .join(ev_agg, on="order_id", how="left")
            .withColumn("category", F.coalesce(F.col("category"), F.lit("unknown")))
            .withColumn("region", F.coalesce(F.col("region"), F.lit("unknown")))
            .withColumn("unit_cost", F.coalesce(F.col("unit_cost"), F.lit(0.0)))
            .withColumn("avg_event_latency_ms", F.coalesce("avg_event_latency_ms", F.lit(0.0)))
            .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
            .withColumn("discount_amount", F.round(F.col("gross_amount") * (F.col("discount_pct") / 100.0), 2))
            .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
            .withColumn("gross_margin", F.round(F.col("net_amount") - (F.col("quantity") * F.col("unit_cost")), 2))
            .withColumn("order_year", F.year("order_date"))
            .withColumn("order_month", F.lpad(F.month("order_date").cast("string"), 2, "0"))
            .withColumn("_run_id", F.lit(run_id))
            .withColumn("_data_classification", F.lit("confidential_pseudonymized"))
        )

        # Ventana 1: Rolling 7 días calendario reales por región (rangeBetween -6 días en segundos)
        daily_reg = (
            enriched.groupBy("region", "order_date")
            .agg(F.sum("net_amount").alias("daily_rev"))
            .withColumn("_order_epoch", F.unix_timestamp(F.col("order_date").cast("timestamp")))
        )
        win_7d = Window.partitionBy("region").orderBy("_order_epoch").rangeBetween(-6 * 86400, 0)
        daily_reg = daily_reg.withColumn(
            "region_7d_rolling_revenue", F.round(F.sum("daily_rev").over(win_7d), 2)
        ).select("region", "order_date", "region_7d_rolling_revenue")

        # Ventana 2: Ranking de productos por categoría
        prod_cat = enriched.groupBy("category", "product_id").agg(F.sum("net_amount").alias("prod_rev"))
        win_rank = Window.partitionBy("category").orderBy(F.col("prod_rev").desc())
        prod_cat = prod_cat.withColumn("category_product_rank", F.dense_rank().over(win_rank)).select(
            "category", "product_id", "category_product_rank"
        )

        final_df = (
            enriched.join(F.broadcast(daily_reg), on=["region", "order_date"], how="left")
            .join(F.broadcast(prod_cat), on=["category", "product_id"], how="left")
            .withColumn("order_date", F.date_format(F.col("order_date"), "yyyy-MM-dd"))
        )

        # Inspección del plan físico optimizado
        final_df.explain(mode="formatted")

        (
            final_df.repartition("order_year", "order_month")
            .write.mode("overwrite")
            .option("compression", codec)
            .partitionBy("order_year", "order_month")
            .parquet(output_dir)
        )
        opt_ms = round((time.perf_counter() - t_opt_0) * 1000.0, 2)

        return {
            "engine": "spark",
            "run_id": run_id,
            "parquet_codec": codec,
            "valid_rows": valid_count,
            "quarantined_rows": quarantine_count,
            "skewed_customers_count": skewed_cnt,
            "salted_customers_count": salted_cnt,
            "skewed_agg_ms": skewed_ms,
            "salted_agg_ms": salted_ms,
            "optimized_pipeline_ms": opt_ms,
            "output_path": output_dir,
            "quarantine_path": quarantine_out if quarantine_count > 0 else None,
        }
    finally:
        if clean_orders is not None:
            clean_orders.unpersist()
        if evaluated_df is not None:
            evaluated_df.unpersist()
        spark.stop()


def run_pyspark_job(config: SparkPipelineConfig) -> dict[str, Any]:
    """Ejecuta el benchmark distribuido real en PySpark generando datos multi-formato (CSV + JSONL + Parquet)."""
    if generate_multi_format_dataset is None:
        raise RuntimeError("Ejecutá spark_job.py con --input-base y --output-base en modo standalone.")

    paths = generate_multi_format_dataset(
        output_dir=config.input_data_dir,
        num_orders=config.dataset_rows,
        seed=config.dataset_seed,
        skew_hot_ratio=config.skew_hot_ratio,
        parquet_codec=config.parquet_codec,
    )
    return _execute_spark_pipeline(
        orders_path=str(paths.orders_parquet if paths.orders_parquet.exists() else paths.orders_csv),
        events_path=str(paths.web_events_jsonl),
        products_path=str(paths.products_parquet),
        stores_path=str(paths.stores_parquet),
        output_dir=str(config.output_parquet_dir / "orders_analytics_spark"),
        quarantine_dir=str(config.quarantine_dir / "spark_quarantine"),
        app_name=config.cloud.spark_app_name,
        num_partitions=config.num_partitions,
        salt_buckets=config.salt_buckets,
        dataset_seed=config.dataset_seed,
        run_id=str(uuid.uuid4()),
        parquet_codec=config.parquet_codec,
        local_mode=True,
    )


def _parse_standalone_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Job PySpark multi-cloud (AWS EMR s3a://, Azure abfss://, GCP gs://) con salida Parquet."
    )
    parser.add_argument("--input-base", required=True, help="URI base con orders.csv/orders.parquet, web_events.jsonl, products.parquet, stores.parquet")
    parser.add_argument("--output-base", required=True, help="URI Parquet destino particionado")
    parser.add_argument("--quarantine-base", required=True, help="URI Parquet de cuarentena con rejection_reason")
    parser.add_argument("--orders-format", choices=("csv", "parquet"), default="csv")
    parser.add_argument("--parquet-codec", choices=("snappy", "zstd", "gzip"), default="snappy")
    parser.add_argument("--app-name", default="retail_distributed_spark_benchmark")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--salt-buckets", type=int, default=8)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--run-id", default="")
    return parser.parse_args(argv)


if __name__ == "__main__":  # pragma: no cover - invocado por spark-submit en EMR / Dataproc / Databricks
    cli_args = _parse_standalone_args()
    base = cli_args.input_base.rstrip("/")
    orders_file = "orders.parquet" if cli_args.orders_format == "parquet" else "orders.csv"
    summary = _execute_spark_pipeline(
        orders_path=f"{base}/{orders_file}",
        events_path=f"{base}/web_events.jsonl",
        products_path=f"{base}/products.parquet",
        stores_path=f"{base}/stores.parquet",
        output_dir=cli_args.output_base.rstrip("/"),
        quarantine_dir=cli_args.quarantine_base.rstrip("/"),
        app_name=cli_args.app_name,
        num_partitions=cli_args.partitions,
        salt_buckets=cli_args.salt_buckets,
        dataset_seed=cli_args.seed,
        run_id=cli_args.run_id or str(uuid.uuid4()),
        parquet_codec=cli_args.parquet_codec,
        local_mode=not _is_cloud_uri(base),
    )
    logger.info("Spark cloud job finalizado: %s", summary)
    sys.exit(0)
