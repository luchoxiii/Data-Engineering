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
    assert "manifest-list" in iceberg_doc["snapshots"][0]
    assert Path(iceberg_doc["snapshots"][0]["manifest-list"]).exists()

    # Lectura externa real con Apache PyIceberg StaticTable (sin usar estado privado _table_state.json)
    from pyiceberg.table import StaticTable

    st = StaticTable.from_metadata(iceberg_meta.resolve().as_posix())
    iceberg_files = [t.file.file_path for t in st.scan().plan_files()]
    assert len(iceberg_files) == 1
    iceberg_parquet = Path(iceberg_files[0]).resolve()

    delta_lines = [json.loads(ln) for ln in delta_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    delta_add = (silver_dir / [a["add"]["path"] for a in delta_lines if "add" in a][0]).resolve()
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


def test_s3_pagination_nested_paths_and_iceberg_history_preserved_across_format_switch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from multicloud_lakehouse.storage import _download_aws_sources

    csv_a = (PROJECT_ROOT / "data" / "sources" / "aws_s3" / "orders_aws.csv").read_bytes()
    csv_b = csv_a.replace(b"MC-2025-0001", b"MC-2025-9901")

    calls: list[dict] = []

    class _PagedS3:
        def list_objects_v2(self, **kwargs: object) -> dict:
            calls.append(dict(kwargs))
            if "ContinuationToken" not in kwargs:
                return {
                    "Contents": [{"Key": "raw/2025/03/01/orders.csv", "Size": len(csv_a)}],
                    "IsTruncated": True,
                    "NextContinuationToken": "tok-page-2",
                }
            return {
                "Contents": [{"Key": "raw/2025/03/02/orders.csv", "Size": len(csv_b)}],
                "IsTruncated": False,
            }

        def download_file(self, bucket: str, key: str, dst: str) -> None:
            Path(dst).write_bytes(csv_a if "03/01" in key else csv_b)

    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.client = lambda svc, region_name=None: _PagedS3()  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "boto3", fake_boto3)

    cfg = _make_cfg(tmp_path / "paged", execution_mode="cloud")
    objs = _download_aws_sources(cfg, tmp_path / "stage")
    assert len(calls) == 2
    assert len(objs) == 2
    assert objs[0].local_path != objs[1].local_path
    assert objs[0].local_path.read_bytes() != objs[1].local_path.read_bytes()

    # Cambiar both -> delta -> iceberg preserva los snapshots previos de Iceberg
    tdir = tmp_path / "preserve_iceberg"
    t0 = pa.Table.from_pylist([{"id": "1", "v": 1}])
    t1 = pa.Table.from_pylist([{"id": "1", "v": 2}])
    t2 = pa.Table.from_pylist([{"id": "1", "v": 3}])
    write_open_table(tdir, "t", "silver", t0, format_mode="both")
    write_open_table(tdir, "t", "silver", t1, format_mode="delta")
    c2 = write_open_table(tdir, "t", "silver", t2, format_mode="iceberg")
    assert c2.iceberg_metadata_path is not None
    meta = json.loads((tdir / c2.iceberg_metadata_path).read_text(encoding="utf-8"))
    assert len(meta["snapshots"]) == 2


def test_audit_fixes_iceberg_external_bronze_reconstruct_concurrency_ties_and_fx_finops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import concurrent.futures
    import multicloud_lakehouse.table_formats as tf_mod
    from multicloud_lakehouse.finops import CloudRateCard
    from multicloud_lakehouse.pipeline import reconstruct_silver_from_bronze

    # 1. Compatibilidad Iceberg v2 externa: borrar _table_state.json y leer igual vía PyIceberg StaticTable
    cfg = _make_cfg(tmp_path / "ext_run")
    run_multicloud_lakehouse(cfg)
    silver_dir = tmp_path / "ext_run" / "lakehouse" / "silver" / "orders_unified"
    (silver_dir / "_table_state.json").unlink()
    ext_rows = read_open_table_version(silver_dir).to_pylist()
    assert len(ext_rows) == 11

    # 2. Bronze completo (currency + discount_pct + customer_email_sha) permite reconstruir Silver exactamente
    bronze_dir = tmp_path / "ext_run" / "lakehouse" / "bronze" / "orders_raw"
    bronze_tbl = read_open_table_version(bronze_dir)
    assert {"raw_currency", "raw_discount_pct", "customer_email_sha"}.issubset(set(bronze_tbl.column_names))
    rebuilt_silver = reconstruct_silver_from_bronze(bronze_tbl)
    assert rebuilt_silver == sorted(ext_rows, key=lambda r: r["order_id"])

    # 3. Escritura concurrente coordinada + recuperación ante fallo intermedio
    conc_dir = tmp_path / "concurrent_tbl"

    def _writer(i: int) -> int:
        tbl = pa.Table.from_pylist([{"id": str(i), "val": i * 10}])
        commit = write_open_table(conc_dir, "conc", "silver", tbl, format_mode="both")
        return commit.version

    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        versions = sorted(pool.map(_writer, range(6)))
    assert versions == [0, 1, 2, 3, 4, 5]

    # Simular fallo mid-commit al escribir metadatos -> versión previa intacta y lock liberado
    before_rows = read_open_table_version(conc_dir).to_pylist()

    def _boom(*_args: object, **_kwargs: object) -> tuple[str, str]:
        raise RuntimeError("simulated mid-commit crash")

    with monkeypatch.context() as mp:
        mp.setattr(tf_mod, "_write_iceberg_v2_metadata", _boom)
        with pytest.raises(RuntimeError, match="simulated mid-commit crash"):
            write_open_table(conc_dir, "conc", "silver", pa.Table.from_pylist([{"id": "bad", "val": 999}]), format_mode="iceberg")
    assert not (conc_dir / ".commit.lock").exists()
    assert read_open_table_version(conc_dir).to_pylist() == before_rows

    # 4. Empates de deduplicación determinísticos sin importar orden de entrada
    tie_a = tmp_path / "tie_a"
    tie_b = tmp_path / "tie_b"
    row_1 = "T-1,2025-03-10,C-1,a@example.com,EUROPE,cloud_hardware,1,100.0,0,EUR,completed,2025-03-10T10:00:00Z,first"
    row_2 = "T-1,2025-03-10,C-1,a@example.com,EUROPE,cloud_hardware,3,250.0,5,EUR,completed,2025-03-10T10:00:00Z,second"
    hdr = "order_id,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
    (tie_a / "aws_s3").mkdir(parents=True)
    (tie_b / "aws_s3").mkdir(parents=True)
    (tie_a / "aws_s3" / "t.csv").write_text(hdr + row_1 + "\n" + row_2 + "\n", encoding="utf-8")
    (tie_b / "aws_s3" / "t.csv").write_text(hdr + row_2 + "\n" + row_1 + "\n", encoding="utf-8")

    run_multicloud_lakehouse(_make_cfg(tmp_path / "out_a", sources_dir=tie_a))
    run_multicloud_lakehouse(_make_cfg(tmp_path / "out_b", sources_dir=tie_b))
    rows_a = read_open_table_version(tmp_path / "out_a" / "lakehouse" / "silver" / "orders_unified").to_pylist()
    rows_b = read_open_table_version(tmp_path / "out_b" / "lakehouse" / "silver" / "orders_unified").to_pylist()
    assert rows_a == rows_b

    # 5. FX parametrizado por fecha + FinOps regional y distinción ESTIMATED_MODEL vs OBSERVED_BILLING
    fx_custom = {("EUR", "2025-03-01"): 1.20}
    run_multicloud_lakehouse(_make_cfg(tmp_path / "out_fx", sources_dir=tie_a), fx_rates=fx_custom)
    fx_rows = read_open_table_version(tmp_path / "out_fx" / "lakehouse" / "silver" / "orders_unified").to_pylist()
    assert fx_rows[0]["net_amount_usd"] != rows_a[0]["net_amount_usd"]

    est_eu = estimate_multicloud_tco(region="eu-west-1", effective_date="2026-04-01")
    est_us = estimate_multicloud_tco(region="us-east-1", effective_date="2026-04-01")
    assert all(s.cost_basis == "ESTIMATED_MODEL" for s in est_eu)
    assert est_eu[0].total_monthly_usd > est_us[0].total_monthly_usd

    obs = estimate_multicloud_tco(
        observed_costs_usd={"aws_single_cloud": 1500.0},
        rate_cards={"aws_single_cloud": CloudRateCard(25.0, 2.0, 50.0, 90.0, "high_aws_lock_in")},
    )
    aws_obs = next(s for s in obs if s.scenario == "aws_single_cloud")
    assert aws_obs.cost_basis == "OBSERVED_BILLING"
    assert aws_obs.observed_monthly_usd == 1500.0
    assert aws_obs.variance_vs_observed_usd is not None


def test_audit_round2_schema_change_missing_artifact_and_cloud_publish_retry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys
    import types
    from multicloud_lakehouse.catalog import FederatedCatalog

    # 1. Cambio de esquema int32 -> int64 con mismo valor NO debe ser idempotent_noop
    sch_dir = tmp_path / "schema_change"
    t_i32 = pa.Table.from_pydict({"n": pa.array([1], type=pa.int32())})
    t_i64 = pa.Table.from_pydict({"n": pa.array([1], type=pa.int64())})
    c0 = write_open_table(sch_dir, "nums", "silver", t_i32, format_mode="both")
    c1 = write_open_table(sch_dir, "nums", "silver", t_i64, format_mode="both")
    assert c0.idempotent_noop is False
    assert c1.idempotent_noop is False
    assert c1.version == 1
    assert read_open_table_version(sch_dir).schema.field("n").type == pa.int64()

    # 2. Estado sin archivo Parquet físico: repetir escritura NO devuelve no-op y recupera la tabla
    (sch_dir / c1.parquet_file).unlink()
    c2 = write_open_table(sch_dir, "nums", "silver", t_i64, format_mode="both")
    assert c2.idempotent_noop is False
    assert c2.version == 2
    assert read_open_table_version(sch_dir).to_pylist() == [{"n": 1}]

    # 3. Fallo en un proveedor cloud (gcp_gcs) tras commit local -> reintento re-publica solo el pendiente
    aws_csv = (PROJECT_ROOT / "data" / "sources" / "aws_s3" / "orders_aws.csv").read_bytes()
    az_jsonl = (PROJECT_ROOT / "data" / "sources" / "azure_adls" / "orders_azure.jsonl").read_bytes()
    gcp_csv = (PROJECT_ROOT / "data" / "sources" / "gcp_gcs" / "orders_gcp.csv").read_bytes()
    uploads: dict[str, int] = {"aws": 0, "azure": 0, "gcp": 0}
    fail_gcp = {"active": True}

    class _FakeS3:
        def list_objects_v2(self, Bucket: str, Prefix: str) -> dict:
            return {"Contents": [{"Key": "raw/orders_aws.csv", "Size": len(aws_csv)}]}

        def download_file(self, bucket: str, key: str, dst: str) -> None:
            Path(dst).write_bytes(aws_csv)

        def upload_file(self, src: str, bucket: str, key: str) -> None:
            uploads["aws"] += 1

    class _FakeFileClient:
        def download_file(self):
            return types.SimpleNamespace(readall=lambda: az_jsonl)

        def upload_data(self, data: bytes, overwrite: bool = True) -> None:
            uploads["azure"] += 1

    class _FakeFSClient:
        def get_paths(self, path: str):
            return [types.SimpleNamespace(name="raw/orders_azure.jsonl", is_directory=False, content_length=len(az_jsonl))]

        def get_file_client(self, rel_name: str) -> _FakeFileClient:
            return _FakeFileClient()

    class _FakeDLService:
        def __init__(self, account_url: str, credential: object) -> None:
            pass

        def get_file_system_client(self, container: str) -> _FakeFSClient:
            return _FakeFSClient()

    class _FakeBlob:
        def __init__(self, name: str, size: int = 0) -> None:
            self.name, self.size = name, size

        def download_to_filename(self, dst: str) -> None:
            Path(dst).write_bytes(gcp_csv)

        def upload_from_filename(self, src: str) -> None:
            if fail_gcp["active"]:
                raise ConnectionError("simulated gcp_gcs outage")
            uploads["gcp"] += 1

    class _FakeGCSBucket:
        def list_blobs(self, prefix: str):
            return [_FakeBlob("raw/orders_gcp.csv", len(gcp_csv))]

        def blob(self, name: str) -> _FakeBlob:
            return _FakeBlob(name)

    class _FakeGCSClient:
        def __init__(self, project: str) -> None:
            pass

        def bucket(self, name: str) -> _FakeGCSBucket:
            return _FakeGCSBucket()

    fake_boto3 = types.ModuleType("boto3")
    fake_boto3.client = lambda svc, region_name=None: _FakeS3()  # type: ignore[attr-defined]
    fake_az = types.ModuleType("azure")
    fake_az_id = types.ModuleType("azure.identity")
    fake_az_id.DefaultAzureCredential = lambda: object()  # type: ignore[attr-defined]
    fake_az_st = types.ModuleType("azure.storage")
    fake_az_dl = types.ModuleType("azure.storage.filedatalake")
    fake_az_dl.DataLakeServiceClient = _FakeDLService  # type: ignore[attr-defined]
    fake_az.identity = fake_az_id  # type: ignore[attr-defined]
    fake_az.storage = fake_az_st  # type: ignore[attr-defined]
    fake_az_st.filedatalake = fake_az_dl  # type: ignore[attr-defined]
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

    cfg = _make_cfg(tmp_path / "cloud_retry", execution_mode="cloud")
    with pytest.raises(RuntimeError, match="gcp_gcs"):
        run_multicloud_lakehouse(cfg)
    cat = FederatedCatalog(cfg.catalog_db_path, cfg.catalog_name)
    assert cat.pending_cloud_providers(f"{cfg.catalog_name}.bronze.orders_raw", 0) == ["gcp_gcs"]
    aws_before_retry = uploads["aws"]

    # Reintento con gcp_gcs recuperado: aunque bronze fue idempotent_noop, debe completar gcp_gcs sin re-subir aws_s3 de bronze
    fail_gcp["active"] = False
    rep = run_multicloud_lakehouse(cfg)
    assert rep.rows_silver_unique == 11
    assert uploads["gcp"] > 0
    assert cat.pending_cloud_providers(f"{cfg.catalog_name}.bronze.orders_raw", 0) == []
    assert cat.pending_cloud_providers(f"{cfg.catalog_name}.silver.orders_unified", 0) == []
    assert cat.pending_cloud_providers(f"{cfg.catalog_name}.gold.executive_cloud_kpis", 0) == []
    # Re-ejecución completamente idempotente ya no re-sube a ningún proveedor
    tot_before = dict(uploads)
    run_multicloud_lakehouse(cfg)
    assert uploads == tot_before and aws_before_retry > 0


def test_audit_round3_rebuild_tie_parity_fx_validation_and_multiprocess_os_lock(
    tmp_path: Path,
) -> None:
    import subprocess
    import sys
    import time
    from multicloud_lakehouse.pipeline import reconstruct_silver_from_bronze, resolve_fx_rate

    # 1. Desempate idéntico entre ruta en vivo y reconstruct_silver_from_bronze (cantidades 1 vs 2, misma fecha y nube)
    dup_src = tmp_path / "dup_tie_src"
    (dup_src / "aws_s3").mkdir(parents=True)
    hdr = "order_id,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
    r_q1 = "MC-TIE-1,2025-03-10,C-1,tie@example.com,EUROPE,cloud_hardware,1,100.0,0,EUR,completed,2025-03-10T10:00:00Z,q1"
    r_q2 = "MC-TIE-1,2025-03-10,C-1,tie@example.com,EUROPE,cloud_hardware,2,100.0,0,EUR,completed,2025-03-10T10:00:00Z,q2"
    (dup_src / "aws_s3" / "t.csv").write_text(hdr + r_q1 + "\n" + r_q2 + "\n", encoding="utf-8")

    cfg_tie = _make_cfg(tmp_path / "tie_out", sources_dir=dup_src)
    rep_tie = run_multicloud_lakehouse(cfg_tie)
    live_silver = read_open_table_version(tmp_path / "tie_out" / "lakehouse" / "silver" / "orders_unified").to_pylist()
    bronze_tbl = read_open_table_version(tmp_path / "tie_out" / "lakehouse" / "bronze" / "orders_raw")
    rebuilt = reconstruct_silver_from_bronze(bronze_tbl)
    assert live_silver == rebuilt
    assert rep_tie.fx_rates_applied.get("EUR@2025-03-10") == 1.08

    # 2. Tasa negativa / NaN / Inf rechazada explícitamente
    for bad_rate in (-1.0, 0.0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="finita y > 0"):
            resolve_fx_rate("EUR", "2025-03-10", {("EUR", "2025-03-10"): bad_rate})

    # 3. Fecha anterior a todas las tasas históricas provistas falla con política explícita (sin fallback silencioso a 1.08)
    with pytest.raises(ValueError, match="No existe tasa FX vigente"):
        resolve_fx_rate("EUR", "2020-01-01", {("EUR", "2030-01-01"): 1.25})
    assert resolve_fx_rate("EUR", "2020-01-01", {("EUR", "2030-01-01"): 1.25}, missing_rate_policy="default_fallback") == 1.08

    # 4. Lock exclusivo entre DOS PROCESOS reales: B no entra mientras A siga activo aunque stale_seconds=0.05 y A dure 0.25s
    lock_dir = tmp_path / "mp_lock"
    lock_dir.mkdir()
    events_log = tmp_path / "mp_events.log"
    worker_code = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from multicloud_lakehouse.table_formats import _commit_lock\n"
        "d, logf, tag, hold = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], float(sys.argv[4])\n"
        "with _commit_lock(d, timeout_seconds=10.0, stale_seconds=0.05):\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:enter\\n')\n"
        "    time.sleep(hold)\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:exit\\n')\n"
    )
    proc_a = subprocess.Popen([sys.executable, "-c", worker_code, str(lock_dir), str(events_log), "A", "0.35"])
    proc_b: subprocess.Popen[bytes] | None = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if events_log.exists() and "A:enter" in events_log.read_text(encoding="utf-8"):
                break
            time.sleep(0.01)
        time.sleep(0.08)  # A ya superó stale_seconds=0.05 pero sigue vivo dentro del lock
        proc_b = subprocess.Popen([sys.executable, "-c", worker_code, str(lock_dir), str(events_log), "B", "0.05"])
        assert proc_a.wait(timeout=10) == 0
        assert proc_b.wait(timeout=10) == 0
    finally:
        if proc_a.poll() is None:
            proc_a.kill()
            proc_a.wait(timeout=5)
        if proc_b is not None and proc_b.poll() is None:
            proc_b.kill()
            proc_b.wait(timeout=5)
    lines = [ln.strip() for ln in events_log.read_text(encoding="utf-8").splitlines() if ln.strip()]
    assert lines == ["A:enter", "A:exit", "B:enter", "B:exit"]


def test_audit_round4_utf8_serializer_hash_parity_and_decimal_price_total_consistency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import multicloud_lakehouse.table_formats as tf_mod
    from multicloud_lakehouse.pipeline import reconstruct_silver_from_bronze

    # 1. Hash idéntico con orjson vs json stdlib para cadenas UTF-8 ('café')
    tbl_utf8 = pa.Table.from_pylist([{"id": "1", "label": "café"}])
    hash_default = tf_mod._compute_canonical_sha256(tbl_utf8, ("id",))
    with monkeypatch.context() as mp:
        mp.setattr(tf_mod, "_orjson", None)
        hash_stdlib = tf_mod._compute_canonical_sha256(tbl_utf8, ("id",))
    assert hash_default == hash_stdlib

    # 2. Precio 1.005 x 3 -> unit_price=1.01 y net_amount_usd=3.03 (consistente en vivo y rebuild)
    dec_src = tmp_path / "dec_src"
    (dec_src / "aws_s3").mkdir(parents=True)
    hdr = "order_id,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
    row = "MC-DEC-1,2025-03-10,C-1,dec@example.com,NORTH_AMERICA,cloud_hardware,3,1.005,0,USD,completed,2025-03-10T10:00:00Z,cafe\n"
    (dec_src / "aws_s3" / "d.csv").write_text(hdr + row, encoding="utf-8")

    cfg = _make_cfg(tmp_path / "dec_out", sources_dir=dec_src)
    run_multicloud_lakehouse(cfg)
    silver = read_open_table_version(tmp_path / "dec_out" / "lakehouse" / "silver" / "orders_unified").to_pylist()
    bronze = read_open_table_version(tmp_path / "dec_out" / "lakehouse" / "bronze" / "orders_raw")
    rebuilt = reconstruct_silver_from_bronze(bronze)
    assert silver == rebuilt
    assert silver[0]["unit_price"] == 1.01
    assert silver[0]["net_amount_usd"] == 3.03
    assert round(silver[0]["unit_price"] * silver[0]["quantity"], 2) == silver[0]["net_amount_usd"]


def test_audit_round5_fx_rejects_predated_eur_without_silent_fallback(tmp_path: Path) -> None:
    from multicloud_lakehouse.pipeline import reconstruct_silver_from_bronze, resolve_fx_rate

    # 1. Consultar EUR en 1900-01-01 (anterior a DATED_FX_TO_USD) debe fallar por defecto sin fallback silencioso a 1.08
    with pytest.raises(ValueError, match="No existe tasa FX vigente"):
        resolve_fx_rate("EUR", "1900-01-01")

    # Solo cuando se solicita explícitamente allow_static_fallback=True se entrega el estimado estático
    assert resolve_fx_rate("EUR", "1900-01-01", allow_static_fallback=True) == 1.08

    # 2. En el pipeline completo, una orden EUR de 1900-01-01 se envía a cuarentena (missing_fx_rate) en lugar de usar 1.08
    old_src = tmp_path / "old_fx_src"
    (old_src / "aws_s3").mkdir(parents=True)
    hdr = "order_id,order_date,customer_id,customer_email,region,category,quantity,unit_price,discount_pct,currency,status,updated_at,notes\n"
    old_row = "MC-OLD-1900,1900-01-01,C-OLD,old@example.com,EUROPE,cloud_hardware,2,100.00,0,EUR,completed,1900-01-01T10:00:00Z,historical\n"
    (old_src / "aws_s3" / "old.csv").write_text(hdr + old_row, encoding="utf-8")

    cfg = _make_cfg(tmp_path / "old_fx_out", sources_dir=old_src)
    rep = run_multicloud_lakehouse(cfg)
    assert rep.rows_silver_unique == 0
    assert rep.rows_quarantined == 1
    q_text = (tmp_path / "old_fx_out" / "quarantine" / "quarantine_multicloud.csv").read_text(encoding="utf-8")
    assert "missing_fx_rate" in q_text

    # Paridad en rebuild desde Bronze: la orden sin tasa FX vigente tampoco se promueve a Silver
    bronze = read_open_table_version(tmp_path / "old_fx_out" / "lakehouse" / "bronze" / "orders_raw")
    assert reconstruct_silver_from_bronze(bronze) == []





