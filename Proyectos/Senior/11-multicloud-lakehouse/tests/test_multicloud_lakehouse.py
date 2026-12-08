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
