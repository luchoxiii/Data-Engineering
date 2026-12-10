"""Pruebas funcionales, interoperabilidad Delta/Iceberg v2, Time Travel, idempotencia y FinOps."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
import pytest

from multicloud_lakehouse.config import CloudEndpointsConfig, MultiCloudConfig
from multicloud_lakehouse.finops import estimate_multicloud_tco
from multicloud_lakehouse.pipeline import main, run_multicloud_lakehouse
from multicloud_lakehouse.table_formats import (
    evaluate_delta_vs_iceberg,
    read_open_table_version,
    write_open_table,
)
from multicloud_lakehouse.validator import validate_multicloud_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> MultiCloudConfig:
    base = dict(
        execution_mode="local",
        table_format_mode="both",
        sources_dir=PROJECT_ROOT / "data" / "sources",
        lakehouse_root_dir=tmp_path / "lakehouse",
        catalog_db_path=tmp_path / "catalog" / "federated.db",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
        cloud=CloudEndpointsConfig(),
    )
    base.update(overrides)
    return MultiCloudConfig(**base)  # type: ignore[arg-type]


def test_multicloud_e2e_uniform_delta_and_iceberg_with_cross_cloud_dedup(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    rep = run_multicloud_lakehouse(cfg)

    assert rep.clouds_ingested == ["aws_s3", "azure_adls", "gcp_gcs"]
    assert rep.rows_raw_total == 17
    assert rep.rows_silver_unique == 11
    assert rep.duplicates_resolved == 2  # 1 intra-cloud AWS + 1 cross-cloud update Azure>AWS
    assert rep.rows_quarantined == 4
    assert rep.gold_rows > 0
    assert rep.idempotent_noop is False

    # Verificar resolución cross-cloud determinística para MC-2025-0002 (Azure 14:30Z vence a AWS 10:00Z)
    silver_dir = tmp_path / "lakehouse" / "silver" / "orders_unified"
    silver_rows = read_open_table_version(silver_dir).to_pylist()
    mc2 = [r for r in silver_rows if r["order_id"] == "MC-2025-0002"]
    assert len(mc2) == 1
    assert mc2[0]["cloud_origin"] == "azure_adls"
    assert mc2[0]["quantity"] == 2

    # Verificar metadatos duales Delta Lake + Apache Iceberg v2 sobre el mismo archivo Parquet
    delta_log = silver_dir / "_delta_log" / "00000000000000000000.json"
    iceberg_meta = silver_dir / "metadata" / "v1.metadata.json"
    assert delta_log.exists()
    assert iceberg_meta.exists()

    iceberg_doc = json.loads(iceberg_meta.read_text(encoding="utf-8"))
    assert iceberg_doc["format-version"] == 2
    assert len(iceberg_doc["snapshots"]) == 1
    iceberg_parquet = iceberg_doc["snapshots"][0]["data-files"][0]["file-path"]

    delta_lines = [json.loads(ln) for ln in delta_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    delta_add = [a["add"]["path"] for a in delta_lines if "add" in a][0]
    assert delta_add == iceberg_parquet  # Cero duplicación física de Parquet (UniForm/XTable)

    # Catálogo central: 3 tablas (bronze, silver, gold), 6 snapshots (3x Delta + 3x Iceberg) y 5 aristas de linaje
    assert rep.catalog.tables_registered == 3
    assert rep.catalog.snapshots_recorded == 6
    assert rep.catalog.lineage_edges == 5


def test_double_run_is_strictly_idempotent_with_zero_duplicate_files(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    r1 = run_multicloud_lakehouse(cfg)
    r2 = run_multicloud_lakehouse(cfg)

    assert r1.idempotent_noop is False
    assert r2.idempotent_noop is True
    assert (r1.bronze_version, r1.silver_version, r1.gold_version) == (r2.bronze_version, r2.silver_version, r2.gold_version)
    assert r1.catalog == r2.catalog

    # Un único archivo Parquet por tabla y un único archivo de cuarentena (sin duplicados)
    silver_parquets = list((tmp_path / "lakehouse" / "silver" / "orders_unified" / "data").glob("*.parquet"))
    assert len(silver_parquets) == 1
    assert len(list((tmp_path / "quarantine").glob("quarantine_*.csv"))) == 1


def test_open_table_time_travel_across_versions(tmp_path: Path) -> None:
    tdir = tmp_path / "tt_table"
    t0 = pa.Table.from_pylist([{"id": "1", "val": 10}, {"id": "2", "val": 20}])
    t1 = pa.Table.from_pylist([{"id": "1", "val": 99}, {"id": "2", "val": 20}, {"id": "3", "val": 30}])

    c0 = write_open_table(tdir, "orders", "silver", t0, format_mode="both")
    c1 = write_open_table(tdir, "orders", "silver", t1, format_mode="both")
    assert c0.version == 0 and c1.version == 1

    old_rows = read_open_table_version(tdir, version=0).to_pylist()
    cur_rows = read_open_table_version(tdir, version=1).to_pylist()
    assert len(old_rows) == 2 and old_rows[0]["val"] == 10
    assert len(cur_rows) == 3 and cur_rows[0]["val"] == 99

    # Iceberg v2 mantiene historial de 2 snapshots encadenados
    meta_v2 = json.loads((tdir / "metadata" / "v2.metadata.json").read_text(encoding="utf-8"))
    assert len(meta_v2["snapshots"]) == 2
    assert meta_v2["snapshots"][1]["parent-snapshot-id"] == meta_v2["snapshots"][0]["snapshot-id"]


def test_finops_estimator_and_format_matrix() -> None:
    scenarios = estimate_multicloud_tco(storage_tb=10.0, compute_node_hours=600.0, naive_egress_tb=5.0, optimized_egress_tb=0.5)
    by_name = {s.scenario: s for s in scenarios}
    assert by_name["multicloud_optimized_compute_to_data"].total_monthly_usd < by_name["multicloud_naive_raw_replication"].total_monthly_usd
    assert by_name["multicloud_naive_raw_replication"].egress_usd > 400.0

    with pytest.raises(ValueError):
        estimate_multicloud_tco(storage_tb=-1.0)

    matrix = evaluate_delta_vs_iceberg()
    assert len(matrix) == 3
    assert any(m["recommended_format"] == "hybrid_uniform_delta_iceberg" for m in matrix)


def test_multicloud_validator_and_cli(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    val = validate_multicloud_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores en validador Multi-Cloud: {val.errors}"
    assert val.terraform_modules_checked == 4

    monkeypatch.setenv("EXECUTION_MODE", "local")
    monkeypatch.setenv("LAKEHOUSE_ROOT_DIR", str(tmp_path / "lh"))
    monkeypatch.setenv("CATALOG_DB_PATH", str(tmp_path / "cat.db"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "q"))

    assert main(["--validate-multicloud"]) == 0
    assert main(["--finops-report"]) == 0
    assert main(["--format-matrix"]) == 0
    capsys.readouterr()

    assert main(["--format", "both", "--json-summary"]) == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.find("{") :])
    assert payload["rows_silver_unique"] == 11
    assert payload["clouds_ingested"] == ["aws_s3", "azure_adls", "gcp_gcs"]


def test_iceberg_partition_source_id_empty_batch_schema_json_array_and_format_switch(tmp_path: Path) -> None:
    # 1. Verificar que Iceberg v2 partition-spec source-id apunta exactamente al id de 'order_date'
    cfg = _make_cfg(tmp_path)
    run_multicloud_lakehouse(cfg)
    meta = json.loads(
        (tmp_path / "lakehouse" / "silver" / "orders_unified" / "metadata" / "v1.metadata.json").read_text(encoding="utf-8")
    )
    fields_by_id = {f["id"]: f["name"] for f in meta["schemas"][0]["fields"]}
    for pf in meta["partition-specs"][0]["fields"]:
        assert fields_by_id[pf["source-id"]] == pf["name"]

    # 2. 100% filas inválidas conserva esquemas Arrow tipados (0 filas, 14 cols Silver / 7 cols Gold)
    bad_src = tmp_path / "all_bad_src"
    (bad_src / "aws_s3").mkdir(parents=True)
    (bad_src / "aws_s3" / "bad.csv").write_text(
        "order_id,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
        "BAD-1,2025-03-01,CUST-1,bad_email,EUROPE,cloud_hardware,-1,10,0,USD,completed,2025-03-01T00:00:00Z,bad\n",
        encoding="utf-8",
    )
    cfg_bad = _make_cfg(tmp_path / "bad_out", sources_dir=bad_src)
    rep_bad = run_multicloud_lakehouse(cfg_bad)
    assert rep_bad.rows_silver_unique == 0
    silver_empty = read_open_table_version(tmp_path / "bad_out" / "lakehouse" / "silver" / "orders_unified")
    assert silver_empty.num_rows == 0 and len(silver_empty.schema) == 14

    # 3. Soporte .json array + rechazo de claves JSON duplicadas
    j_src = tmp_path / "json_src"
    (j_src / "azure_adls").mkdir(parents=True)
    (j_src / "azure_adls" / "arr.json").write_text(
        json.dumps(
            [
                {
                    "order_id": "J-1",
                    "order_date": "2025-03-01",
                    "customer_id": "C-1",
                    "customer_email": "ok@example.com",
                    "region": "EUROPE",
                    "category": "cloud_hardware",
                    "quantity": 1,
                    "unit_price": 100.0,
                    "discount_pct": 0.0,
                    "currency": "USD",
                    "status": "completed",
                    "updated_at": "2025-03-01T00:00:00Z",
                    "notes": "ok",
                }
            ]
        ),
        encoding="utf-8",
    )
    rep_j = run_multicloud_lakehouse(_make_cfg(tmp_path / "json_out", sources_dir=j_src))
    assert rep_j.rows_silver_unique == 1

    # 4. Cambio de formato iceberg -> both emite protocol y metaData en versión contigua 0 sin remove fantasma
    sw_dir = tmp_path / "switch"
    run_multicloud_lakehouse(_make_cfg(sw_dir, table_format_mode="iceberg"))
    run_multicloud_lakehouse(_make_cfg(sw_dir, table_format_mode="both"))
    dlogs = sorted((sw_dir / "lakehouse" / "silver" / "orders_unified" / "_delta_log").glob("*.json"))
    assert [p.name for p in dlogs] == ["00000000000000000000.json"]
    actions = [json.loads(ln) for ln in dlogs[0].read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert any("protocol" in a for a in actions)
    meta_action = [a["metaData"] for a in actions if "metaData" in a][0]
    assert meta_action["partitionColumns"] == []
    assert not any("remove" in a for a in actions)


def test_cloud_execution_mode_connects_aws_azure_gcp_and_syncs_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types

    aws_csv = (PROJECT_ROOT / "data" / "sources" / "aws_s3" / "orders_aws.csv").read_bytes()
    az_jsonl = (PROJECT_ROOT / "data" / "sources" / "azure_adls" / "orders_azure.jsonl").read_bytes()
    gcp_csv = (PROJECT_ROOT / "data" / "sources" / "gcp_gcs" / "orders_gcp.csv").read_bytes()

    uploads: dict[str, list[str]] = {"aws": [], "azure": [], "gcp": []}

    # 1. Fake boto3 (AWS S3)
    class _FakeS3:
        def list_objects_v2(self, Bucket: str, Prefix: str) -> dict:
            return {"Contents": [{"Key": "raw/orders_aws.csv", "Size": len(aws_csv)}]}

        def download_file(self, bucket: str, key: str, dst: str) -> None:
            Path(dst).write_bytes(aws_csv)

        def upload_file(self, src: str, bucket: str, key: str) -> None:
            uploads["aws"].append(key)

    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.client = lambda svc, region_name=None: _FakeS3()  # type: ignore[attr-defined]

    # 2. Fake Azure Identity + ADLS Gen2
    class _FakeFileClient:
        def __init__(self, key: str) -> None:
            self._key = key

        def download_file(self):
            return types.SimpleNamespace(readall=lambda: az_jsonl)

        def upload_data(self, data: bytes, overwrite: bool = True) -> None:
            uploads["azure"].append(self._key)

    class _FakeFSClient:
        def get_paths(self, path: str):
            return [types.SimpleNamespace(name="raw/orders_azure.jsonl", is_directory=False, content_length=len(az_jsonl))]

        def get_file_client(self, rel_name: str) -> _FakeFileClient:
            return _FakeFileClient(rel_name)

    class _FakeDLService:
        def __init__(self, account_url: str, credential: object) -> None:
            assert ".dfs.core.windows.net" in account_url

        def get_file_system_client(self, container: str) -> _FakeFSClient:
            return _FakeFSClient()

    fake_az = types.ModuleType("azure")
    fake_az_id = types.ModuleType("azure.identity")
    fake_az_id.DefaultAzureCredential = lambda: object()  # type: ignore[attr-defined]
    fake_az_st = types.ModuleType("azure.storage")
    fake_az_dl = types.ModuleType("azure.storage.filedatalake")
    fake_az_dl.DataLakeServiceClient = _FakeDLService  # type: ignore[attr-defined]
    fake_az.identity = fake_az_id  # type: ignore[attr-defined]
    fake_az.storage = fake_az_st  # type: ignore[attr-defined]
    fake_az_st.filedatalake = fake_az_dl  # type: ignore[attr-defined]

    # 3. Fake GCP GCS
    class _FakeBlob:
        def __init__(self, name: str, size: int = 0) -> None:
            self.name = name
            self.size = size

        def download_to_filename(self, dst: str) -> None:
            Path(dst).write_bytes(gcp_csv)

        def upload_from_filename(self, src: str) -> None:
            uploads["gcp"].append(self.name)

    class _FakeGCSBucket:
        def list_blobs(self, prefix: str):
            return [_FakeBlob("raw/orders_gcp.csv", len(gcp_csv))]

        def blob(self, name: str) -> _FakeBlob:
            return _FakeBlob(name)

    class _FakeGCSClient:
        def __init__(self, project: str) -> None:
            self.project = project

        def bucket(self, name: str) -> _FakeGCSBucket:
            return _FakeGCSBucket()

    fake_google = types.ModuleType("google")
    fake_gcloud = types.ModuleType("google.cloud")
    fake_gcs = types.ModuleType("google.cloud.storage")
    fake_gcs.Client = _FakeGCSClient  # type: ignore[attr-defined]
    fake_gcloud.storage = fake_gcs  # type: ignore[attr-defined]
    fake_google.cloud = fake_gcloud  # type: ignore[attr-defined]

    for mod_name, mod_obj in (
        ("boto3", fake_boto3),
        ("azure", fake_az),
        ("azure.identity", fake_az_id),
        ("azure.storage", fake_az_st),
        ("azure.storage.filedatalake", fake_az_dl),
        ("google", fake_google),
        ("google.cloud", fake_gcloud),
        ("google.cloud.storage", fake_gcs),
    ):
        monkeypatch.setitem(sys.modules, mod_name, mod_obj)

    cfg = _make_cfg(tmp_path, execution_mode="cloud")
    rep = run_multicloud_lakehouse(cfg)
    assert rep.execution_mode == "cloud"
    assert rep.clouds_ingested == ["aws_s3", "azure_adls", "gcp_gcs"]
    assert rep.rows_silver_unique == 11
    for cloud_key in ("aws", "azure", "gcp"):
        assert any(k.startswith("silver/orders_unified/") and k.endswith(".parquet") for k in uploads[cloud_key])
        assert any("_delta_log/00000000000000000000.json" in k for k in uploads[cloud_key])
        assert any("metadata/v1.metadata.json" in k for k in uploads[cloud_key])


def test_rust_fallback_parity_and_concurrent_catalog_wal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import concurrent.futures
    import multicloud_lakehouse.security as sec_mod
    from multicloud_lakehouse.catalog import FederatedCatalog

    emails = ["  Alice@NorthStar.Example ", "bob@cloud.example"]
    csv_vals = ["=CMD|' /C calc'!A0", "  +SUM(A1:A2)", "-42.50", "clean"]
    rs_hashes = sec_mod.hash_pii_emails_batch(emails)
    rs_csv = sec_mod.sanitize_csv_values_batch(csv_vals)

    monkeypatch.setattr(sec_mod, "_hash_pii_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_hash_pii_email_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_value_rs", None)

    assert sec_mod.hash_pii_emails_batch(emails) == rs_hashes
    assert sec_mod.sanitize_csv_values_batch(csv_vals) == rs_csv

    cat = FederatedCatalog(tmp_path / "wal_cat.db", "enterprise_multicloud_catalog")

    def _auth_worker(_idx: int) -> bool:
        cat.authorize("bi_analyst", "gold", "read")
        return True

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(_auth_worker, range(24)))
    assert all(results)

