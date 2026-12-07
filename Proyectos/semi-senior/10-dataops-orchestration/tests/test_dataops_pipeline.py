"""Pruebas funcionales y de integración del orquestador DataOps (DAGs, retries, timeouts, backfills e idempotencia)."""

from __future__ import annotations

import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest

from dataops_orchestration.config import DataOpsConfig, PostgresConfig
from dataops_orchestration.dag_engine import (
    CycleDetectedError,
    TaskNode,
    execute_dag,
    topological_sort_tasks,
)
from dataops_orchestration.dataops_validator import validate_dataops_artifacts
from dataops_orchestration.pipeline import main, run_backfill, run_daily_dag, run_single_stage
from dataops_orchestration.tasks import task_publish_metrics_and_alerts

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(tmp_path: Path, **overrides: object) -> DataOpsConfig:
    base = dict(
        db_backend="sqlite",
        local_db_path=tmp_path / "dataops.db",
        postgres=PostgresConfig(),
        source_data_dir=PROJECT_ROOT / "data" / "source",
        quarantine_dir=tmp_path / "quarantine",
        project_root=PROJECT_ROOT,
        max_input_file_mb=50,
        max_retries=2,
        retry_backoff_ms=5,
        task_timeout_seconds=10.0,
        sla_seconds=30.0,
        error_rate_alert_threshold=0.15,
    )
    base.update(overrides)
    return DataOpsConfig(**base)  # type: ignore[arg-type]


def test_topological_sort_detects_cycles_and_missing_upstreams() -> None:
    cyclic = [
        TaskNode("a", lambda _: None, upstream_ids=("b",)),
        TaskNode("b", lambda _: None, upstream_ids=("a",)),
    ]
    with pytest.raises(CycleDetectedError):
        topological_sort_tasks(cyclic)

    missing = [TaskNode("a", lambda _: None, upstream_ids=("ghost",))]
    with pytest.raises(ValueError, match="inexistente"):
        topological_sort_tasks(missing)


def test_dag_engine_retries_transient_failure_and_succeeds() -> None:
    calls = {"n": 0}

    def flaky(_: dict) -> str:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient_network_blip")
        return "ok"

    tasks = [
        TaskNode("t1", flaky, retries=2, retry_backoff_ms=1, timeout_seconds=5.0),
        TaskNode("t2", lambda _: "done", upstream_ids=("t1",), retries=0),
    ]
    res = execute_dag("test_dag", "run_1", "2025-03-01", tasks, {})
    assert res.status == "SUCCESS"
    assert res.task_results[0].attempts == 2
    assert res.task_results[1].status == "SUCCESS"


def test_dag_engine_enforces_timeout_and_blocks_downstream() -> None:
    def slow(_: dict) -> None:
        time.sleep(0.5)

    downstream_called = {"flag": False}

    def downstream(_: dict) -> None:
        downstream_called["flag"] = True

    tasks = [
        TaskNode("slow_task", slow, retries=0, timeout_seconds=0.05),
        TaskNode("downstream_task", downstream, upstream_ids=("slow_task",), retries=0),
    ]
    res = execute_dag("timeout_dag", "run_t", "2025-03-01", tasks, {})
    assert res.status == "FAILED"
    assert res.task_results[0].status == "FAILED"
    assert "TaskTimeoutError" in res.task_results[0].error_message
    assert res.task_results[1].status == "UPSTREAM_FAILED"
    assert downstream_called["flag"] is False


def test_daily_dag_end_to_end_and_quarantine_alert(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    summary = run_daily_dag(cfg, logical_date="2025-03-01")
    assert summary.status == "SUCCESS"
    assert summary.rows_read == 7
    assert summary.rows_valid == 4
    assert summary.rows_quarantined == 2
    assert summary.duplicates_removed == 1
    assert summary.mart_rows == 4
    assert summary.error_rate_pct > 15.0
    assert any("HIGH_QUARANTINE_RATE" in a for a in summary.alerts_emitted)
    assert all(st == "SUCCESS" for st in summary.task_statuses.values())

    # Verificar cuarentena sanitizada CWE-1236
    q_files = list((tmp_path / "quarantine").glob("quarantine_*.csv"))
    assert len(q_files) == 1
    q_text = q_files[0].read_text(encoding="utf-8")
    assert "'=CMD|' /C calc'!A0" in q_text


def test_multiday_backfill_is_strictly_idempotent(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    b1 = run_backfill(cfg, start_date="2025-03-01", end_date="2025-03-03")
    assert b1.runs_succeeded == 3
    assert b1.runs_failed == 0
    assert b1.dates_processed == ["2025-03-01", "2025-03-02", "2025-03-03"]
    assert b1.total_valid_rows == 12

    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        landing_1 = conn.execute("SELECT COUNT(*) FROM orders_landing").fetchone()[0]
        marts_1 = conn.execute("SELECT COUNT(*), ROUND(SUM(net_revenue), 2) FROM mart_daily_sales").fetchone()

    # Segunda ejecución del mismo backfill no debe duplicar ni alterar totales
    b2 = run_backfill(cfg, start_date="2025-03-01", end_date="2025-03-03")
    assert b2.runs_succeeded == 3

    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        landing_2 = conn.execute("SELECT COUNT(*) FROM orders_landing").fetchone()[0]
        marts_2 = conn.execute("SELECT COUNT(*), ROUND(SUM(net_revenue), 2) FROM mart_daily_sales").fetchone()
        audit_runs = conn.execute("SELECT COUNT(*) FROM dag_run_audit").fetchone()[0]

    assert landing_1 == landing_2 == 12
    assert marts_1 == marts_2
    assert audit_runs == 6


def test_quality_gate_failure_stops_metrics_publication(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)

    def corrupt_mart(ctx: dict) -> dict:
        with closing(sqlite3.connect(cfg.local_db_path)) as conn:
            conn.execute(
                """
                INSERT INTO mart_daily_sales (
                    order_date, region, category, completed_orders, cancelled_orders,
                    total_units, gross_revenue, net_revenue, avg_order_value, updated_utc
                ) VALUES ('2025-03-01', 'EUROPE', 'home', 1, 0, 1, 10.0, -5.0, -5.0, '2025-03-01T00:00:00Z')
                """
            )
            conn.commit()
        return {"corrupted": True}

    summary = run_daily_dag(cfg, logical_date="2025-03-01", task_overrides={"dbt_run_models": corrupt_mart})
    assert summary.status == "FAILED"
    assert summary.task_statuses["dbt_test_quality"] == "FAILED"
    assert summary.task_statuses["publish_ops_metrics_and_alerts"] == "UPSTREAM_FAILED"


def test_dataops_validator_passes_all_controls() -> None:
    report = validate_dataops_artifacts(PROJECT_ROOT)
    assert report.passed, f"Errores de validación DataOps: {report.errors}"
    assert report.dags_checked >= 2
    assert report.dbt_models_checked >= 3
    assert len(report.checks_passed) >= 10


def test_cli_validate_and_backfill_json_summary(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DB_BACKEND", "sqlite")
    monkeypatch.setenv("LOCAL_DB_PATH", str(tmp_path / "cli.db"))
    monkeypatch.setenv("QUARANTINE_DIR", str(tmp_path / "q"))

    rc_val = main(["--validate-dataops"])
    assert rc_val == 0

    rc_bf = main(["--start-date", "2025-03-01", "--end-date", "2025-03-02", "--json-summary"])
    assert rc_bf == 0
    out = capsys.readouterr().out
    payload = json.loads(out[out.find("{") :])
    assert payload["runs_succeeded"] == 2
    assert payload["runs_failed"] == 0


def test_no_duplicate_quarantine_or_alerts_on_retry_and_rerun(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    calls = {"n": 0}

    def flaky_publish(ctx: dict) -> dict:
        res = task_publish_metrics_and_alerts(ctx)
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient_after_alert_insert")
        return res

    s1 = run_daily_dag(cfg, "2025-03-01", task_overrides={"publish_ops_metrics_and_alerts": flaky_publish})
    s2 = run_daily_dag(cfg, "2025-03-01")
    assert s1.status == "SUCCESS" and s2.status == "SUCCESS"
    # Un único archivo de cuarentena idempotente por fecha lógica (sin duplicados)
    q_files = list((tmp_path / "quarantine").glob("quarantine_*.csv"))
    assert len(q_files) == 1
    assert q_files[0].name == "quarantine_2025-03-01.csv"

    # En la corrida con retry no debe haber alertas duplicadas para el mismo run_id
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        per_run = conn.execute(
            "SELECT COUNT(*) FROM sla_alerts WHERE run_id = ?",
            (s1.run_id,),
        ).fetchone()[0]
    assert per_run == 1


def test_fuzz_overflow_null_sentinels_duplicate_headers_and_cross_date_mart(tmp_path: Path) -> None:
    src = tmp_path / "src"
    src.mkdir()
    (src / "orders_2025-03-10.csv").write_text(
        "order_id,order_date,customer_id,customer_email,store_id,region,category,quantity,unit_price,discount_pct,status,notes\n"
        "ORD-OVERFLOW,2025-03-10,CUST-1,a@example.com,STR-1,EUROPE,home,10,1e308,0,completed,ok\n"
        "ORD-BADMAIL,2025-03-10,CUST-2,@,STR-1,EUROPE,home,1,10.0,0,completed,ok\n"
        "ORD-NULLCUST,2025-03-10,null,a@example.com,N/A,EUROPE,home,1,10.0,0,completed,ok\n"
        "ORD-CROSSDATE,2025-03-09,CUST-3,c@example.com,STR-1,EUROPE,home,1,50.0,0,completed,late_order\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path, source_data_dir=src)
    s = run_daily_dag(cfg, "2025-03-10")
    assert s.status == "SUCCESS"
    assert s.rows_valid == 1
    assert s.rows_quarantined == 3

    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        marts = conn.execute("SELECT order_date, net_revenue FROM mart_daily_sales").fetchall()
    assert ("2025-03-09", 50.0) in marts

    # Encabezados CSV duplicados deben fallar explícitamente
    (src / "orders_2025-03-11.csv").write_text(
        "order_id,ORDER_ID,order_date,customer_id,customer_email,store_id,region,category,quantity,unit_price,discount_pct,status,notes\n"
        "A,B,2025-03-11,C1,a@example.com,S1,EUROPE,home,1,10,0,completed,ok\n",
        encoding="utf-8",
    )
    s_dup = run_daily_dag(cfg, "2025-03-11")
    assert s_dup.status == "FAILED"
    assert s_dup.task_statuses["extract_orders_batch"] == "FAILED"


def test_airflow_single_stages_no_duplicate_quarantine_and_real_metrics(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    run_single_stage(cfg, "validate", "2025-03-01")
    run_single_stage(cfg, "load", "2025-03-01")
    m = run_single_stage(cfg, "metrics", "2025-03-01")
    assert len(list((tmp_path / "quarantine").glob("quarantine_*.csv"))) == 1
    assert m["error_rate_pct"] > 15.0

