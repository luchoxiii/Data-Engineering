"""Pruebas del validador dbt-bigquery, linaje DAG y optimizaciones SQL."""

from __future__ import annotations

import shutil
from pathlib import Path

from bq_warehouse.dbt_validator import validate_dbt_project

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_dbt_project_passes_all_dag_optimization_and_security_checks() -> None:
    report = validate_dbt_project(PROJECT_ROOT / "dbt", PROJECT_ROOT / "sql")
    assert report.is_valid, f"Errores inesperados: {report.errors}"
    assert set(report.models_found) == {
        "stg_customers",
        "stg_products",
        "stg_orders",
        "int_orders_enriched",
        "dim_customers",
        "dim_products",
        "fct_orders",
        "mart_daily_kpis",
        "mart_customer_ltv",
        "vw_customer_ltv_masked",
    }
    assert "raw_retail.raw_orders" in report.sources_found
    assert "custom_schema_macro_present" in report.checks_passed
    assert "staging_nan_inf_and_timestamp_safe" in report.checks_passed
    assert "incremental_partitioned_clustered_fact" in report.checks_passed
    assert "dbt_governance_meta_complete" in report.checks_passed
    assert "bigquery_finops_governance_labels" in report.checks_passed
    assert "bigquery_retention_labels_and_masked_view" in report.checks_passed
    assert "dbt_tests_and_unit_tests_complete" in report.checks_passed
    mermaid = report.to_mermaid()
    assert "flowchart LR" in mermaid
    assert "fct_orders" in mermaid


def test_dbt_validator_detects_missing_schema_macro_and_bad_sql(tmp_path: Path) -> None:
    dbt_copy = tmp_path / "dbt"
    shutil.copytree(PROJECT_ROOT / "dbt", dbt_copy)
    (dbt_copy / "macros" / "generate_schema_name.sql").unlink()

    report = validate_dbt_project(dbt_copy)
    assert not report.is_valid
    assert any("generate_schema_name.sql" in e for e in report.errors)


def test_dbt_validator_detects_select_star_and_leaked_keyfile(tmp_path: Path) -> None:
    dbt_copy = tmp_path / "dbt"
    shutil.copytree(PROJECT_ROOT / "dbt", dbt_copy)

    # Inyectar anti-patrón SELECT * y fuga de clave privada
    bad_model = dbt_copy / "models" / "marts" / "mart_daily_kpis.sql"
    bad_model.write_text("{{ config(materialized='table') }}\nSELECT * FROM {{ ref('fct_orders') }}\n", encoding="utf-8")
    bad_profile = dbt_copy / "profiles.yml"
    bad_profile.write_text(
        bad_profile.read_text(encoding="utf-8") + "\n# -----BEGIN PRIVATE KEY-----\n",
        encoding="utf-8",
    )

    report = validate_dbt_project(dbt_copy)
    assert not report.is_valid
    joined = " | ".join(report.errors)
    assert "SELECT *" in joined
    assert "credencial GCP" in joined


def test_bigquery_loader_uploads_gcs_and_loads_with_explicit_location(monkeypatch, tmp_path: Path) -> None:
    import sys
    import types
    from bq_warehouse.bigquery_loader import run_bigquery_raw_load
    from bq_warehouse.config import BigQueryConfig, WarehouseConfig

    # Verifica soporte para regiones GCP largas (>20 caracteres) como northamerica-northeast1
    bq_cfg = BigQueryConfig(
        project_id="my-gcp-project-07",
        bucket_name="my-bq-bucket-07",
        location="northamerica-northeast1",
    )
    cfg = WarehouseConfig(
        execution_mode="bigquery",
        bigquery=bq_cfg,
        source_data_dir=PROJECT_ROOT / "data" / "source",
        warehouse_db_path=tmp_path / "unused.db",
        parquet_marts_dir=tmp_path / "pq",
        quarantine_dir=tmp_path / "q",
        dbt_project_dir=PROJECT_ROOT / "dbt",
        project_root=PROJECT_ROOT,
    )

    uploaded_blobs: list[str] = []
    loaded_calls: list[dict] = []

    class _FakeBlob:
        def __init__(self, name: str) -> None:
            self.name = name

        def upload_from_filename(self, filename: str, content_type: str = "") -> None:
            uploaded_blobs.append(self.name)

    class _FakeBucket:
        def blob(self, name: str) -> _FakeBlob:
            return _FakeBlob(name)

    class _FakeStorageClient:
        def __init__(self, project: str) -> None:
            self.project = project

        def bucket(self, name: str) -> _FakeBucket:
            return _FakeBucket()

    class _FakeJob:
        def result(self) -> None:
            return None

    class _FakeDataset:
        def __init__(self, ref: str) -> None:
            self.ref = ref
            self.location = None
            self.labels = None
            self.default_table_expiration_ms = None

    class _FakeBQClient:
        def __init__(self, project: str, location: str) -> None:
            self.project = project
            self.location = location

        def create_dataset(self, ds, exists_ok: bool = False) -> None:
            assert ds.location == "northamerica-northeast1"
            assert exists_ok is True

        def load_table_from_uri(self, uris, table_id: str, job_config, location: str) -> _FakeJob:
            loaded_calls.append(
                {
                    "uris": uris,
                    "table_id": table_id,
                    "location": location,
                    "write_disposition": job_config.get("write_disposition"),
                }
            )
            return _FakeJob()

        def get_table(self, table_id: str):
            return types.SimpleNamespace(num_rows=5)

    fake_google = types.ModuleType("google")
    fake_cloud = types.ModuleType("google.cloud")
    fake_storage = types.ModuleType("google.cloud.storage")
    fake_bq = types.ModuleType("google.cloud.bigquery")
    fake_storage.Client = _FakeStorageClient  # type: ignore[attr-defined]
    fake_bq.Client = _FakeBQClient  # type: ignore[attr-defined]
    fake_bq.Dataset = _FakeDataset  # type: ignore[attr-defined]
    fake_bq.SchemaField = lambda name, ftype: (name, ftype)  # type: ignore[attr-defined]
    fake_bq.LoadJobConfig = lambda **kw: kw  # type: ignore[attr-defined]
    fake_bq.SourceFormat = types.SimpleNamespace(CSV="CSV")  # type: ignore[attr-defined]
    fake_bq.WriteDisposition = types.SimpleNamespace(
        WRITE_TRUNCATE="WRITE_TRUNCATE",
        WRITE_APPEND="WRITE_APPEND",
    )  # type: ignore[attr-defined]
    fake_cloud.storage = fake_storage  # type: ignore[attr-defined]
    fake_cloud.bigquery = fake_bq  # type: ignore[attr-defined]
    fake_google.cloud = fake_cloud  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "google", fake_google)
    monkeypatch.setitem(sys.modules, "google.cloud", fake_cloud)
    monkeypatch.setitem(sys.modules, "google.cloud.storage", fake_storage)
    monkeypatch.setitem(sys.modules, "google.cloud.bigquery", fake_bq)

    summary = run_bigquery_raw_load(cfg)
    assert summary.location == "northamerica-northeast1"
    assert summary.files_uploaded == 4
    assert len(loaded_calls) == 3
    assert all(c["location"] == "northamerica-northeast1" for c in loaded_calls)
    assert "raw/customers/customers.csv" in uploaded_blobs
    orders_call = next(c for c in loaded_calls if c["table_id"].endswith(".raw_orders"))
    assert orders_call["write_disposition"] == "WRITE_APPEND"

    # Lote parcial jamás trunca raw_orders (incluso si se pasara full_refresh=True)
    loaded_calls.clear()
    partial = PROJECT_ROOT / "data" / "source" / "orders_batch_2.csv"
    run_bigquery_raw_load(cfg, batch_files=[partial], full_refresh=True)
    partial_orders_call = next(c for c in loaded_calls if c["table_id"].endswith(".raw_orders"))
    assert partial_orders_call["write_disposition"] == "WRITE_APPEND"

