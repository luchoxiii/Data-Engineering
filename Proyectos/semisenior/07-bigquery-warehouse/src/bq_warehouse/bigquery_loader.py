"""Cargador productivo GCP (Cloud Storage -> BigQuery Raw) para `EXECUTION_MODE=bigquery`.

Sube los CSV fuente al bucket GCS privado y carga `raw_retail.raw_customers`,
`raw_retail.raw_products` y `raw_retail.raw_orders` en BigQuery respetando `BQ_LOCATION`,
esquemas explícitos STRING (tolerantes a filas corruptas para limpieza en dbt) y labels de gobernanza.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import WarehouseConfig
from .logger import get_logger
from .sanitize import check_file_size

logger = get_logger(__name__)

RAW_TABLE_SCHEMAS: dict[str, tuple[str, ...]] = {
    "raw_customers": ("customer_id", "full_name", "email", "country", "segment", "signup_date"),
    "raw_products": ("product_id", "product_name", "category", "brand", "unit_cost", "list_price"),
    "raw_orders": (
        "order_id",
        "order_date",
        "customer_id",
        "product_id",
        "channel",
        "status",
        "quantity",
        "unit_price",
        "discount_pct",
        "updated_at",
    ),
}


@dataclass(frozen=True)
class BigQueryLoadSummary:
    project_id: str
    location: str
    bucket_name: str
    raw_dataset: str
    files_uploaded: int
    customers_rows: int
    products_rows: int
    orders_rows: int


def _ensure_dataset(bq_client: Any, bigquery_mod: Any, project_id: str, dataset_id: str, location: str) -> None:
    ds_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery_mod.Dataset(ds_ref)
    dataset.location = location
    dataset.labels = {
        "owner": "data-platform-team",
        "domain": "retail",
        "classification": "restricted_pii",
    }
    dataset.default_table_expiration_ms = 90 * 86400 * 1000
    bq_client.create_dataset(dataset, exists_ok=True)


def run_bigquery_raw_load(
    config: WarehouseConfig,
    batch_files: list[Path] | None = None,
    *,
    full_refresh: bool = False,
) -> BigQueryLoadSummary:
    """Sube CSVs a GCS y ejecuta load jobs explícitos hacia BigQuery `raw_retail`.

    Por defecto `raw_orders` usa `WRITE_APPEND` para que cargar un lote parcial
    nunca sobrescriba ni destruya el histórico completo; solo usa `WRITE_TRUNCATE`
    cuando `full_refresh=True` y se pasan todos los lotes (`batch_files is None`).
    """
    try:
        from google.cloud import bigquery, storage
    except ImportError as exc:
        raise RuntimeError(
            "EXECUTION_MODE='bigquery' requiere instalar `pip install -e .[bigquery]` "
            "(google-cloud-bigquery, google-cloud-storage, dbt-bigquery) y autenticar vía "
            "`gcloud auth application-default login`."
        ) from exc

    cust_path = config.source_data_dir / "customers.csv"
    prod_path = config.source_data_dir / "products.csv"
    is_partial_batch = batch_files is not None
    if batch_files is None:
        order_files = sorted(config.source_data_dir.glob("orders_batch_*.csv"))
        if not order_files:
            raise FileNotFoundError(f"No se encontraron lotes orders_batch_*.csv en {config.source_data_dir}")
    else:
        order_files = list(batch_files)

    for fpath in [cust_path, prod_path, *order_files]:
        check_file_size(fpath, config.max_input_file_mb)

    project_id = config.bigquery.project_id
    bucket_name = config.bigquery.bucket_name
    location = config.bigquery.location
    raw_ds = config.bigquery.raw_dataset

    storage_client = storage.Client(project=project_id)
    bucket = storage_client.bucket(bucket_name)

    uploaded = 0
    bucket.blob("raw/customers/customers.csv").upload_from_filename(str(cust_path), content_type="text/csv")
    uploaded += 1
    bucket.blob("raw/products/products.csv").upload_from_filename(str(prod_path), content_type="text/csv")
    uploaded += 1

    order_uris: list[str] = []
    for ofile in order_files:
        blob_name = f"raw/orders/{ofile.name}"
        bucket.blob(blob_name).upload_from_filename(str(ofile), content_type="text/csv")
        order_uris.append(f"gs://{bucket_name}/{blob_name}")
        uploaded += 1

    bq_client = bigquery.Client(project=project_id, location=location)
    _ensure_dataset(bq_client, bigquery, project_id, raw_ds, location)

    def _load_table(table_name: str, uris: str | list[str], write_disposition: Any) -> int:
        schema = [bigquery.SchemaField(col, "STRING") for col in RAW_TABLE_SCHEMAS[table_name]]
        job_cfg = bigquery.LoadJobConfig(
            schema=schema,
            source_format=bigquery.SourceFormat.CSV,
            skip_leading_rows=1,
            write_disposition=write_disposition,
            allow_jagged_rows=False,
        )
        table_id = f"{project_id}.{raw_ds}.{table_name}"
        job = bq_client.load_table_from_uri(uris, table_id, job_config=job_cfg, location=location)
        job.result()
        tbl = bq_client.get_table(table_id)
        return int(tbl.num_rows or 0)

    orders_disposition = (
        bigquery.WriteDisposition.WRITE_TRUNCATE
        if (full_refresh and not is_partial_batch)
        else bigquery.WriteDisposition.WRITE_APPEND
    )
    cust_rows = _load_table(
        "raw_customers",
        f"gs://{bucket_name}/raw/customers/customers.csv",
        bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    prod_rows = _load_table(
        "raw_products",
        f"gs://{bucket_name}/raw/products/products.csv",
        bigquery.WriteDisposition.WRITE_TRUNCATE,
    )
    ord_rows = _load_table("raw_orders", order_uris, orders_disposition)

    summary = BigQueryLoadSummary(
        project_id=project_id,
        location=location,
        bucket_name=bucket_name,
        raw_dataset=raw_ds,
        files_uploaded=uploaded,
        customers_rows=cust_rows,
        products_rows=prod_rows,
        orders_rows=ord_rows,
    )
    logger.info(
        "Carga GCS -> BigQuery completada | project=%s | location=%s | dataset=%s | customers=%d | products=%d | orders=%d",
        summary.project_id,
        summary.location,
        summary.raw_dataset,
        summary.customers_rows,
        summary.products_rows,
        summary.orders_rows,
    )
    return summary
