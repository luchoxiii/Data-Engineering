"""Pruebas funcionales de gobierno, Great Expectations, linaje, retención, idempotencia y CLI."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from data_governance.config import GovernanceConfig
from data_governance.lineage import LineageCycleError, LineageEdge, LineageGraph, load_lineage_graph
from data_governance.pipeline import main, run_governance_audit
from data_governance.quality_engine import evaluate_dataset_suite
from data_governance.validator import validate_governance_artifacts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> GovernanceConfig:
    base = dict(
        governance_mode="local",
        catalog_dir=PROJECT_ROOT / "catalog",
        expectations_dir=PROJECT_ROOT / "expectations",
        policies_dir=PROJECT_ROOT / "policies",
        datasets_dir=PROJECT_ROOT / "data" / "datasets",
        governance_db_path=tmp_path / "gov.db",
        reports_dir=tmp_path / "reports",
        project_root=PROJECT_ROOT,
    )
    base.update(overrides)
    return GovernanceConfig(**base)  # type: ignore[arg-type]


def test_e2e_governance_audit_detects_retention_violation_and_is_idempotent(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    r1 = run_governance_audit(cfg, reference_date_str="2025-03-15")
    r2 = run_governance_audit(cfg, reference_date_str="2025-03-15")

    assert r1.datasets_inventoried == 4
    assert r1.glossary_terms == 6
    assert r1.lineage_edges == 4
    assert r1.avg_dq_score_pct == 100.0
    assert r1.datasets_meeting_sla == 4
    # crm_customers_raw contiene 1 registro de 2023-01-10 (>365 días de retención GDPR)
    assert r1.total_retention_violations == 1
    assert r1.overall_status == "ATTENTION_REQUIRED"

    # Doble ejecución estrictamente idempotente (sin duplicados en catálogo ni reportes)
    with closing(sqlite3.connect(cfg.governance_db_path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM catalog_datasets").fetchone()[0] == 4
        assert conn.execute("SELECT COUNT(*) FROM business_glossary").fetchone()[0] == 6
        assert conn.execute("SELECT COUNT(*) FROM dataset_lineage").fetchone()[0] == 4
        assert conn.execute("SELECT COUNT(*) FROM dq_evaluations").fetchone()[0] == 4
    assert r1.avg_dq_score_pct == r2.avg_dq_score_pct
    assert (tmp_path / "reports" / "compliance_report_latest.json").exists()
    assert (tmp_path / "reports" / "compliance_summary_latest.csv").exists()


def test_lineage_upstream_downstream_column_mapping_and_cycle_detection() -> None:
    graph = load_lineage_graph(PROJECT_ROOT / "catalog" / "lineage_graph.yaml")
    assert graph.get_upstream("executive_revenue_mart") == [
        "crm_customers_raw",
        "orders_silver",
        "payments_ledger_gold",
    ]
    assert graph.get_downstream_impact("crm_customers_raw") == [
        "executive_revenue_mart",
        "orders_silver",
        "payments_ledger_gold",
    ]
    col_lin = graph.column_lineage_for("orders_silver")
    assert any(c["source_column"] == "customer_email" and c["target_column"] == "customer_email_sha" for c in col_lin)

    with pytest.raises(LineageCycleError):
        LineageGraph(
            [
                LineageEdge("ds_a", "ds_b", "t1", ()),
                LineageEdge("ds_b", "ds_a", "t2", ()),
            ]
        )


def test_great_expectations_engine_catches_bad_data_and_duplicate_headers(tmp_path: Path) -> None:
    bad_csv = tmp_path / "bad.csv"
    bad_csv.write_text(
        "order_id,amount,status\n"
        "O1,100.0,completed\n"
        "O1,NaN,invalid_status\n"
        ",50.0,completed\n",
        encoding="utf-8",
    )
    suite = {
        "expectation_suite_name": "test_suite",
        "expectations": [
            {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "order_id"}},
            {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
            {"expectation_type": "expect_column_values_to_be_between", "kwargs": {"column": "amount", "min_value": 0.0, "max_value": 1000.0}},
            {"expectation_type": "expect_column_values_to_be_in_set", "kwargs": {"column": "status", "value_set": ["completed", "cancelled"]}},
        ],
    }
    rep, _ = evaluate_dataset_suite("bad_ds", bad_csv, suite, "", 0, 90.0, 50)
    assert rep.expectations_passed == 0
    assert rep.dq_score_pct == 0.0
    assert rep.sla_met is False

    dup_hdr = tmp_path / "dup_hdr.csv"
    dup_hdr.write_text("id,ID,val\n1,2,3\n", encoding="utf-8")
    with pytest.raises(ValueError, match="duplicados"):
        evaluate_dataset_suite("dup_ds", dup_hdr, suite, "", 0, 90.0, 50)


def test_validator_and_cli_commands(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    val = validate_governance_artifacts(PROJECT_ROOT)
    assert val.passed, f"Errores de gobierno: {val.errors}"
    assert len(val.checks_passed) >= 12

    monkeypatch.setenv("GOVERNANCE_MODE", "local")
    monkeypatch.setenv("GOVERNANCE_DB_PATH", str(tmp_path / "cli_gov.db"))
    monkeypatch.setenv("REPORTS_DIR", str(tmp_path / "cli_reports"))

    assert main(["--validate-governance"]) == 0
    capsys.readouterr()

    assert main(["--lineage", "orders_silver"]) == 0
    lin = json.loads(capsys.readouterr().out)
    assert lin["upstream"] == ["crm_customers_raw"]

    # Como crm_customers_raw tiene una violación de retención, el CLI gate retorna código 2 (ATTENTION_REQUIRED)
    assert main(["--reference-date", "2025-03-15", "--json-summary"]) == 2
    out = capsys.readouterr().out
    summary = json.loads(out[out.find("{") :])
    assert summary["datasets_inventoried"] == 4
    assert summary["avg_dq_score_pct"] == 100.0
    assert summary["overall_status"] == "ATTENTION_REQUIRED"
    # Con --allow-attention retorna 0 en modo informativo
    assert main(["--reference-date", "2025-03-15", "--allow-attention", "--json-summary"]) == 0
    capsys.readouterr()


def test_lineage_normalization_duplicate_rejection_transitive_and_sha_parity() -> None:
    import csv as _csv
    import hashlib

    graph = load_lineage_graph(PROJECT_ROOT / "catalog" / "lineage_graph.yaml")
    transitive = graph.column_lineage_for("executive_revenue_mart", include_transitive=True)
    assert any(c["source_column"] == "customer_email" and c["target_column"] == "customer_email_sha" for c in transitive)

    # Normalización case-insensitive de bordes y rechazo de aristas duplicadas
    norm_g = LineageGraph([LineageEdge("SRC_A", "DST_B", "t1", ({"source": "x", "target": "y"},))])
    assert len(norm_g.column_lineage_for("dst_b")) == 1
    with pytest.raises(ValueError, match="duplicada"):
        LineageGraph([LineageEdge("ds_a", "ds_b", "t1", ()), LineageEdge("DS_A", "DS_B", "t2", ())])

    # Paridad criptográfica SHA-256 entre crm_customers_raw.csv y orders_silver.csv
    with (PROJECT_ROOT / "data" / "datasets" / "crm_customers_raw.csv").open(encoding="utf-8") as fh:
        crm = {r["customer_id"]: r["customer_email"] for r in _csv.DictReader(fh)}
    with (PROJECT_ROOT / "data" / "datasets" / "orders_silver.csv").open(encoding="utf-8") as fh:
        for row in _csv.DictReader(fh):
            expected = hashlib.sha256(crm[row["customer_id"]].strip().lower().encode("utf-8")).hexdigest()
            assert row["customer_email_sha"] == expected


def test_quality_engine_rejects_extra_cols_partial_regex_and_evaded_retention(tmp_path: Path) -> None:
    from datetime import date

    from data_governance.quality_engine import check_freshness_sla, count_retention_violations

    extra = tmp_path / "extra.csv"
    extra.write_text("id,val\n1,ok,UNEXPECTED_EXTRA\n", encoding="utf-8")
    with pytest.raises(ValueError, match="columnas extra"):
        evaluate_dataset_suite("extra_ds", extra, {"expectations": []}, "", 0, 90.0, 10)

    # fullmatch rechaza sufijos maliciosos cuando el regex no incluye $
    partial = tmp_path / "partial.csv"
    partial.write_text("code\nABC123;DROP TABLE\n", encoding="utf-8")
    rep, _ = evaluate_dataset_suite(
        "partial_ds",
        partial,
        {"expectations": [{"expectation_type": "expect_column_values_to_match_regex", "kwargs": {"column": "code", "regex": r"[A-Z0-9]+"}}]},
        "",
        0,
        90.0,
        10,
    )
    assert rep.expectations_passed == 0

    # Fechas vacías, corruptas y futuras deben contarse como violación de retención (sin bypass silencioso)
    rows = [
        {"dt": "2025-03-14"},  # válida
        {"dt": ""},            # vacía -> violación
        {"dt": "not-a-date"},  # corrupta -> violación
        {"dt": "2026-01-01"},  # futura -> violación
        {"dt": "2020-01-01"},  # expirada -> violación
    ]
    assert count_retention_violations(rows, "dt", 365, date(2025, 3, 15)) == 4
    assert check_freshness_sla([{"dt": "2025-03-15"}], "dt", 24, date(2025, 3, 15)) is True
    assert check_freshness_sla([{"dt": "2025-03-01"}], "dt", 24, date(2025, 3, 15)) is False


def test_gdpr_purge_rbac_freshness_persistence_cloud_sync_and_rust_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import concurrent.futures
    import sys
    import types
    from data_governance.access_control import AccessControlEngine, GovernanceAccessDeniedError
    from data_governance.pipeline import purge_expired_records
    import data_governance.security as sec_mod

    cfg = _make_cfg(tmp_path)

    # 1. Solo privacy_officer puede ejecutar purge_expired; data_steward y bi_analyst deben ser bloqueados
    with pytest.raises(GovernanceAccessDeniedError):
        purge_expired_records(cfg, "crm_customers_raw", actor_role="data_steward", reference_date_str="2025-03-15")
    with pytest.raises(GovernanceAccessDeniedError):
        purge_expired_records(cfg, "crm_customers_raw", actor_role="bi_analyst", reference_date_str="2025-03-15")

    purge_rep = purge_expired_records(cfg, "crm_customers_raw", actor_role="privacy_officer", reference_date_str="2025-03-15")
    assert purge_rep.rows_purged == 1
    assert purge_rep.rows_retained == purge_rep.rows_input - 1
    assert Path(purge_rep.output_file).exists()

    # 2. freshness_sla_met persistido en SQLite dq_evaluations y exportado en compliance_summary_latest.csv
    run_governance_audit(cfg, reference_date_str="2025-03-15")
    with closing(sqlite3.connect(cfg.governance_db_path)) as conn:
        fresh_rows = conn.execute("SELECT dataset_id, freshness_sla_met FROM dq_evaluations").fetchall()
    assert len(fresh_rows) == 4 and all(f == 1 for _, f in fresh_rows)
    csv_header = (tmp_path / "reports" / "compliance_summary_latest.csv").read_text(encoding="utf-8").splitlines()[0]
    assert "freshness_sla_met" in csv_header

    # 3. Concurrencia SQLite WAL en AccessControlEngine (8 hilos, cero locks)
    engine = AccessControlEngine(PROJECT_ROOT / "policies" / "access_matrix.yaml", cfg.governance_db_path)
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        decs = list(pool.map(lambda _: engine.evaluate("bi_analyst", "executive_revenue_mart", "INTERNAL", "read_masked"), range(24)))
    assert all(d.allowed for d in decs)

    # 4. GOVERNANCE_MODE='cloud' conectado a Databricks SDK simulado
    class _FakeCatalogs:
        def get(self, name: str) -> dict:
            return {"name": name}

    class _FakeWorkspaceClient:
        def __init__(self) -> None:
            self.catalogs = _FakeCatalogs()

    fake_db = types.ModuleType("databricks")
    fake_db_sdk = types.ModuleType("databricks.sdk")
    fake_db_sdk.WorkspaceClient = _FakeWorkspaceClient  # type: ignore[attr-defined]
    fake_db.sdk = fake_db_sdk  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "databricks", fake_db)
    monkeypatch.setitem(sys.modules, "databricks.sdk", fake_db_sdk)

    cloud_cfg = _make_cfg(tmp_path / "cloud", governance_mode="cloud")
    cloud_rep = run_governance_audit(cloud_cfg, reference_date_str="2025-03-15")
    assert "unity_catalog:enterprise_prod_catalog" in cloud_rep.cloud_platforms_synced

    # 5. Paridad Rust vs fallback Python puro
    rs_hash = sec_mod.hash_pii_value("  Ana@Synthetic.Example ")
    rs_csv = sec_mod.sanitize_csv_values_batch(["=CMD()", "-12.5", "ok"])
    monkeypatch.setattr(sec_mod, "_hash_pii_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_value_rs", None)
    assert sec_mod.rust_acceleration_status() == {"portfolio_fast_core": False}
    assert sec_mod.hash_pii_value("  Ana@Synthetic.Example ") == rs_hash
    assert sec_mod.sanitize_csv_values_batch(["=CMD()", "-12.5", "ok"]) == rs_csv


def test_audit_fixes_utc_default_hourly_freshness_empty_inventory_exit_code_and_catalog_retirement(
    tmp_path: Path,
) -> None:
    import shutil
    from datetime import datetime, timezone
    from data_governance.catalog_store import GovernanceCatalogStore
    from data_governance.quality_engine import check_freshness_sla

    # 1. Fecha por defecto es UTC actual (no fija 2025-03-15)
    cfg = _make_cfg(tmp_path / "utc_default")
    rep_now = run_governance_audit(cfg)
    assert rep_now.reference_date == datetime.now(timezone.utc).date().isoformat()
    assert rep_now.reference_date != "2025-03-15"

    # 2. Frescura con precisión horaria usando timestamps UTC (distingue 2h vs 8h para SLA=6h)
    ref_ts = datetime(2026, 6, 1, 12, 0, 0, tzinfo=timezone.utc)
    assert check_freshness_sla([{"ts": "2026-06-01T10:00:00Z"}], "ts", 6, ref_ts) is True
    assert check_freshness_sla([{"ts": "2026-06-01T04:00:00Z"}], "ts", 6, ref_ts) is False

    # 3. Inventario vacío nunca devuelve COMPLIANT -> devuelve NO_DATA_INVENTORIED
    empty_cat = tmp_path / "empty_cat"
    shutil.copytree(PROJECT_ROOT / "catalog", empty_cat)
    (empty_cat / "datasets_inventory.yaml").write_text("datasets: []\n", encoding="utf-8")
    cfg_empty = _make_cfg(tmp_path / "empty_run", catalog_dir=empty_cat)
    rep_empty = run_governance_audit(cfg_empty)
    assert rep_empty.datasets_inventoried == 0
    assert rep_empty.overall_status == "NO_DATA_INVENTORIED"

    # 4. Catálogo con bajas explícitas (RETIRED) al sincronizar inventario reducido
    store = GovernanceCatalogStore(cfg.governance_db_path)
    assert len(store.list_dataset_ids()) == 4
    reduced = [
        {
            "dataset_id": "orders_silver",
            "display_name": "Orders Silver",
            "domain": "commerce",
            "layer": "silver",
            "owner": "owner",
            "steward": "steward",
            "description": "desc",
            "classification": "CONFIDENTIAL",
            "retention_days": 365,
            "sla_freshness_hours": 24,
        }
    ]
    store.sync_inventory(reduced, full_sync=True)
    assert store.list_dataset_ids() == ["orders_silver"]
    assert len(store.retired_dataset_ids()) == 3
    with closing(sqlite3.connect(cfg.governance_db_path)) as conn:
        dq_ids = [r[0] for r in conn.execute("SELECT dataset_id FROM dq_evaluations").fetchall()]
    assert dq_ids == ["orders_silver"]


def test_audit_round2_purge_scope_date_separation_volume_weighting_and_dq_history(
    tmp_path: Path,
) -> None:
    import shutil
    from data_governance.catalog_store import GovernanceCatalogStore
    from data_governance.pipeline import purge_expired_records

    # 1 & 2. Purga distingue filtered_export vs in_place_purge y separa expiradas de futuras e inválidas
    ds_copy = tmp_path / "datasets"
    shutil.copytree(PROJECT_ROOT / "data" / "datasets", ds_copy)
    crm_file = ds_copy / "crm_customers_raw.csv"
    crm_file.write_text(
        crm_file.read_text(encoding="utf-8").rstrip("\n")
        + "\nCUST-FUT,Fut,fut@example.com,NA,2026-09-01\nCUST-INV,Inv,inv@example.com,NA,not-a-date\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path / "purge_run", datasets_dir=ds_copy)

    # in_place sin confirm_source_mutation falla explícitamente
    with pytest.raises(ValueError, match="confirm_source_mutation"):
        purge_expired_records(cfg, "crm_customers_raw", actor_role="privacy_officer", reference_date_str="2025-03-15", in_place=True)

    # Exportación filtrada: no muta el origen y separa expired=1, future=1, invalid=1
    before_bytes = crm_file.read_bytes()
    exp_rep = purge_expired_records(cfg, "crm_customers_raw", actor_role="privacy_officer", reference_date_str="2025-03-15")
    assert exp_rep.purge_mode == "filtered_export"
    assert exp_rep.rows_purged == 1
    assert exp_rep.rows_future_date == 1
    assert exp_rep.rows_invalid_date == 1
    assert exp_rep.quarantine_file is not None and Path(exp_rep.quarantine_file).exists()
    assert crm_file.read_bytes() == before_bytes

    # Purga real en origen (in_place=True, confirm_source_mutation=True) actualiza el archivo origen con SHA trazable
    ip_rep = purge_expired_records(
        cfg,
        "crm_customers_raw",
        actor_role="privacy_officer",
        reference_date_str="2025-03-15",
        in_place=True,
        confirm_source_mutation=True,
    )
    assert ip_rep.purge_mode == "in_place_purge"
    assert ip_rep.source_sha256_before != ip_rep.source_sha256_after
    assert Path(ip_rep.output_file) == crm_file

    # 3. Puntuación sensible al volumen (1 fila fallida vs 50% fallidas) + regla crítica bloqueante
    small_fail = tmp_path / "small_fail.csv"
    big_fail = tmp_path / "big_fail.csv"
    small_fail.write_text("id,val\n" + "\n".join(f"{i},10" for i in range(99)) + "\n99,-5\n", encoding="utf-8")
    big_fail.write_text("id,val\n" + "\n".join(f"{i},10" for i in range(50)) + "\n" + "\n".join(f"{i},-5" for i in range(50, 100)) + "\n", encoding="utf-8")
    suite = {
        "expectation_suite_name": "vol_suite",
        "expectations": [
            {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "id"}},
            {"expectation_type": "expect_column_values_to_be_between", "critical": True, "kwargs": {"column": "val", "min_value": 0, "max_value": 100}},
        ],
    }
    rep_small, _ = evaluate_dataset_suite("small", small_fail, suite, "", 0, 40.0, 10)
    rep_big, _ = evaluate_dataset_suite("big", big_fail, suite, "", 0, 40.0, 10)
    assert rep_small.affected_row_rate_pct < rep_big.affected_row_rate_pct
    assert rep_small.row_weighted_dq_score_pct > rep_big.row_weighted_dq_score_pct
    assert rep_small.critical_failures == 1 and rep_small.sla_met is False

    # 4. Historial de calidad preservado por ejecución y fecha de referencia (sin sobrescribir corridas previas)
    hist_cfg = _make_cfg(tmp_path / "hist")
    r_a = run_governance_audit(hist_cfg, reference_date_str="2025-03-14")
    r_b = run_governance_audit(hist_cfg, reference_date_str="2025-03-15")
    assert r_a.run_id != r_b.run_id
    store = GovernanceCatalogStore(hist_cfg.governance_db_path)
    hist = store.get_dq_history("orders_silver")
    assert len(hist) == 2
    assert [h["reference_date"] for h in hist] == ["2025-03-14", "2025-03-15"]


def test_audit_round3_missing_date_col_empty_csv_and_separate_source_output_hashes(
    tmp_path: Path,
) -> None:
    import shutil
    from data_governance.pipeline import purge_expired_records

    # 1. Purga in_place con columna date_column ausente debe fallar SIN modificar el archivo origen
    ds_dir = tmp_path / "ds_missing_col"
    shutil.copytree(PROJECT_ROOT / "data" / "datasets", ds_dir)
    crm = ds_dir / "crm_customers_raw.csv"
    bad_content = "customer_id,customer_name,customer_email\nC1,Ana,ana@example.com\n"
    crm.write_text(bad_content, encoding="utf-8")
    cfg = _make_cfg(tmp_path / "run_missing", datasets_dir=ds_dir)
    with pytest.raises(ValueError, match="ausente"):
        purge_expired_records(
            cfg,
            "crm_customers_raw",
            actor_role="privacy_officer",
            reference_date_str="2025-03-15",
            in_place=True,
            confirm_source_mutation=True,
        )
    assert crm.read_text(encoding="utf-8") == bad_content

    # 2. CSV con solo encabezado (0 filas) NO puede obtener 100% ni sla_met=True
    empty_csv = tmp_path / "header_only.csv"
    empty_csv.write_text("order_id,amount\n", encoding="utf-8")
    suite = {
        "expectation_suite_name": "no_vol_suite",
        "expectations": [
            {"expectation_type": "expect_column_values_to_be_unique", "kwargs": {"column": "order_id"}},
            {"expectation_type": "expect_column_values_to_not_be_null", "kwargs": {"column": "order_id"}},
        ],
    }
    empty_rep, _ = evaluate_dataset_suite("empty_ds", empty_csv, suite, "", 0, 90.0, 10)
    assert empty_rep.row_count == 0
    assert empty_rep.dq_score_pct == 0.0
    assert empty_rep.sla_met is False

    # 3. Exportación filtrada registra por separado source_sha256_before == source_sha256_after != output_sha256
    cfg_exp = _make_cfg(tmp_path / "exp_hashes")
    exp_rep = purge_expired_records(
        cfg_exp,
        "crm_customers_raw",
        actor_role="privacy_officer",
        reference_date_str="2025-03-15",
    )
    assert exp_rep.source_sha256_before == exp_rep.source_sha256_after
    assert exp_rep.output_sha256 != exp_rep.source_sha256_before
    assert exp_rep.backup_file is None

    # Purga in_place sí crea respaldo verificable y cambia source_sha256_after == output_sha256
    ds_dir2 = tmp_path / "ds_inplace"
    shutil.copytree(PROJECT_ROOT / "data" / "datasets", ds_dir2)
    cfg_ip = _make_cfg(tmp_path / "run_ip", datasets_dir=ds_dir2)
    ip_rep = purge_expired_records(
        cfg_ip,
        "crm_customers_raw",
        actor_role="privacy_officer",
        reference_date_str="2025-03-15",
        in_place=True,
        confirm_source_mutation=True,
    )
    assert ip_rep.backup_file is not None and Path(ip_rep.backup_file).exists()
    assert ip_rep.source_sha256_before != ip_rep.source_sha256_after
    assert ip_rep.source_sha256_after == ip_rep.output_sha256


def test_audit_round4_concurrent_purge_cas_abort_and_same_day_future_timestamp(
    tmp_path: Path,
) -> None:
    import shutil
    from data_governance.pipeline import purge_expired_records

    # 1. Purga in-place aborta (CAS) si otro escritor añade una fila al origen entre lectura y reemplazo -> cero pérdida
    ds_dir = tmp_path / "cas_ds"
    shutil.copytree(PROJECT_ROOT / "data" / "datasets", ds_dir)
    crm = ds_dir / "crm_customers_raw.csv"
    cfg = _make_cfg(tmp_path / "cas_run", datasets_dir=ds_dir)
    injected_line = "\nCUST-CONC-NEW,Concurrent,conc@example.com,NA,2025-03-14\n"

    def _inject_row(path: Path) -> None:
        path.write_text(path.read_text(encoding="utf-8").rstrip("\n") + injected_line, encoding="utf-8")

    with pytest.raises(RuntimeError, match="Conflicto de concurrencia"):
        purge_expired_records(
            cfg,
            "crm_customers_raw",
            actor_role="privacy_officer",
            reference_date_str="2025-03-15",
            in_place=True,
            confirm_source_mutation=True,
            _before_replace_hook=_inject_row,
        )
    assert "CUST-CONC-NEW" in crm.read_text(encoding="utf-8")

    # 2. Misma fecha con hora posterior (23:00Z vs referencia 12:00Z) se clasifica como futura y NO se retiene
    ds_ts = tmp_path / "ts_ds"
    shutil.copytree(PROJECT_ROOT / "data" / "datasets", ds_ts)
    crm_ts = ds_ts / "crm_customers_raw.csv"
    crm_ts.write_text(
        "customer_id,customer_name,customer_email,region,created_date\n"
        "C-OK,Ok,ok@example.com,NA,2026-01-02T09:00:00Z\n"
        "C-FUT-SAME-DAY,Fut,fut@example.com,NA,2026-01-02T23:00:00Z\n",
        encoding="utf-8",
    )
    cfg_ts = _make_cfg(tmp_path / "ts_run", datasets_dir=ds_ts)
    rep_ts = purge_expired_records(
        cfg_ts,
        "crm_customers_raw",
        actor_role="privacy_officer",
        reference_date_str="2026-01-02T12:00:00Z",
    )
    assert rep_ts.rows_retained == 1
    assert rep_ts.rows_future_date == 1
    assert rep_ts.rows_purged == 0
    assert "C-FUT-SAME-DAY" not in Path(rep_ts.output_file).read_text(encoding="utf-8")


def test_audit_round5_retention_and_freshness_normalize_timezone_aware_reference_to_utc() -> None:
    from datetime import datetime, timedelta, timezone
    from data_governance.quality_engine import check_freshness_sla, count_retention_violations

    # 2025-03-15T01:00:00+05:00 == 2025-03-14T20:00:00Z (fecha local 15, fecha UTC 14)
    ref_plus5 = datetime(2025, 3, 15, 1, 0, 0, tzinfo=timezone(timedelta(hours=5)))
    # Una fila con fecha UTC 2025-03-15 es FUTURA respecto a 2025-03-14T20:00:00Z y NO debe pasar validación
    assert count_retention_violations([{"dt": "2025-03-15"}], "dt", 365, ref_plus5) == 1
    assert count_retention_violations([{"dt": "2025-03-14"}], "dt", 365, ref_plus5) == 0
    assert count_retention_violations([{"dt": "2025-03-14T21:00:00Z"}], "dt", 365, ref_plus5) == 1
    assert count_retention_violations([{"dt": "2025-03-14T19:00:00Z"}], "dt", 365, ref_plus5) == 0
    assert check_freshness_sla([{"dt": "2025-03-14T21:00:00Z"}], "dt", 6, ref_plus5) is False
    assert check_freshness_sla([{"dt": "2025-03-14T19:00:00Z"}], "dt", 6, ref_plus5) is True

    # 2025-03-15T22:00:00-05:00 == 2025-03-16T03:00:00Z (fecha local 15, fecha UTC 16)
    ref_minus5 = datetime(2025, 3, 15, 22, 0, 0, tzinfo=timezone(timedelta(hours=-5)))
    assert count_retention_violations([{"dt": "2025-03-16"}], "dt", 365, ref_minus5) == 0
    assert count_retention_violations([{"dt": "2025-03-17"}], "dt", 365, ref_minus5) == 1
    assert count_retention_violations([{"dt": "2025-03-16T01:00:00Z"}], "dt", 365, ref_minus5) == 0
    assert count_retention_violations([{"dt": "2025-03-16T04:00:00Z"}], "dt", 365, ref_minus5) == 1
    assert check_freshness_sla([{"dt": "2025-03-16T01:00:00Z"}], "dt", 6, ref_minus5) is True
    assert check_freshness_sla([{"dt": "2025-03-16T04:00:00Z"}], "dt", 6, ref_minus5) is False





