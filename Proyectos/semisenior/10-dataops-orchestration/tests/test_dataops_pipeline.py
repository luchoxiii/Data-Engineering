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


def test_postgres_connection_supports_cloud_sql_unix_socket_and_tls_timeouts(monkeypatch: pytest.MonkeyPatch) -> None:
    import sys
    import types
    from dataops_orchestration.tasks import open_postgres_connection

    captured: list[dict] = []
    fake_psycopg = types.ModuleType("psycopg")

    def _fake_connect(**kwargs: object) -> object:
        captured.append(dict(kwargs))
        return object()

    fake_psycopg.connect = _fake_connect  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "psycopg", fake_psycopg)

    # 1. GCP Cloud SQL Unix socket (omite port y sslmode)
    open_postgres_connection(
        PostgresConfig(host="/cloudsql/proj:us-central1:inst", password="strong_secret_value")
    )
    assert captured[-1]["host"] == "/cloudsql/proj:us-central1:inst"
    assert "port" not in captured[-1]
    assert "lock_timeout=10000" in captured[-1]["options"]
    assert "statement_timeout=60000" in captured[-1]["options"]

    # 2. AWS RDS / Azure PostgreSQL con TLS estricto y sslrootcert
    open_postgres_connection(
        PostgresConfig(
            host="db.prod.rds.amazonaws.com",
            port=5432,
            password="strong_secret_value",
            sslmode="verify-full",
            sslrootcert="/etc/ssl/rds-ca.pem",
        )
    )
    assert captured[-1]["port"] == 5432
    assert captured[-1]["sslmode"] == "verify-full"
    assert captured[-1]["sslrootcert"] == "/etc/ssl/rds-ca.pem"


def test_airflow_dags_import_and_topology_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    import importlib.util
    import sys
    import types

    created_dags: list[object] = []
    edges: list[tuple[str, str]] = []

    class _Node:
        def __init__(self, node_id: str, **kwargs: object) -> None:
            self.node_id = node_id
            self.kwargs = kwargs

        def __rshift__(self, other: "_Node") -> "_Node":
            edges.append((self.node_id, other.node_id))
            return other

    class _FakeDAG:
        def __init__(self, dag_id: str, **kwargs: object) -> None:
            self.dag_id = dag_id
            self.kwargs = kwargs
            created_dags.append(self)

        def __enter__(self) -> "_FakeDAG":
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    class _FakeTaskGroup(_Node):
        def __init__(self, group_id: str, **kwargs: object) -> None:
            super().__init__(group_id, **kwargs)

        def __enter__(self) -> "_FakeTaskGroup":
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    class _FakeOperator(_Node):
        def __init__(self, task_id: str, **kwargs: object) -> None:
            super().__init__(task_id, **kwargs)

    class _FakeParam:
        def __init__(self, **kwargs: object) -> None:
            self.kwargs = kwargs

    mod_airflow = types.ModuleType("airflow")
    mod_airflow.DAG = _FakeDAG  # type: ignore[attr-defined]
    mod_ops = types.ModuleType("airflow.operators")
    mod_bash = types.ModuleType("airflow.operators.bash")
    mod_bash.BashOperator = _FakeOperator  # type: ignore[attr-defined]
    mod_py = types.ModuleType("airflow.operators.python")
    mod_py.PythonOperator = _FakeOperator  # type: ignore[attr-defined]
    mod_utils = types.ModuleType("airflow.utils")
    mod_tg = types.ModuleType("airflow.utils.task_group")
    mod_tg.TaskGroup = _FakeTaskGroup  # type: ignore[attr-defined]
    mod_models = types.ModuleType("airflow.models")
    mod_param = types.ModuleType("airflow.models.param")
    mod_param.Param = _FakeParam  # type: ignore[attr-defined]

    for name, mod in (
        ("airflow", mod_airflow),
        ("airflow.operators", mod_ops),
        ("airflow.operators.bash", mod_bash),
        ("airflow.operators.python", mod_py),
        ("airflow.utils", mod_utils),
        ("airflow.utils.task_group", mod_tg),
        ("airflow.models", mod_models),
        ("airflow.models.param", mod_param),
    ):
        monkeypatch.setitem(sys.modules, name, mod)

    daily_path = PROJECT_ROOT / "dags" / "retail_dataops_daily_dag.py"
    spec_daily = importlib.util.spec_from_file_location("test_daily_dag_mod", daily_path)
    assert spec_daily is not None and spec_daily.loader is not None
    mod_daily = importlib.util.module_from_spec(spec_daily)
    spec_daily.loader.exec_module(mod_daily)

    assert mod_daily.dag.dag_id == "retail_dataops_daily"
    assert mod_daily.dag.kwargs["catchup"] is False
    assert mod_daily.dag.kwargs["max_active_runs"] == 1
    assert mod_daily.dag.kwargs["schedule"] == "0 6 * * *"
    assert callable(mod_daily.dag.kwargs["sla_miss_callback"])
    assert callable(mod_daily.DEFAULT_ARGS["on_failure_callback"])
    assert ("extract_orders_batch", "validate_and_quarantine") in edges
    assert ("validate_and_quarantine", "load_staging_postgres") in edges
    assert ("dbt_run_models", "dbt_test_quality") in edges
    assert ("ingest_and_validate", "dbt_transformations") in edges
    assert ("dbt_transformations", "publish_ops_metrics_and_alerts") in edges
    dbt_cmd = mod_daily.dbt_run.kwargs["bash_command"]
    assert "--project-dir" in dbt_cmd and "--profiles-dir" in dbt_cmd and "--target" in dbt_cmd
    assert "--target-path" in dbt_cmd and "--log-path" in dbt_cmd and "logical_date" in dbt_cmd
    assert dbt_cmd.index("--log-path") < dbt_cmd.index(" run ")
    dbt_test_cmd = mod_daily.dbt_test.kwargs["bash_command"]
    assert dbt_test_cmd.index("--log-path") < dbt_test_cmd.index(" test ")

    bf_path = PROJECT_ROOT / "dags" / "retail_backfill_dag.py"
    spec_bf = importlib.util.spec_from_file_location("test_bf_dag_mod", bf_path)
    assert spec_bf is not None and spec_bf.loader is not None
    mod_bf = importlib.util.module_from_spec(spec_bf)
    spec_bf.loader.exec_module(mod_bf)

    assert mod_bf.dag.dag_id == "retail_dataops_backfill"
    assert mod_bf.dag.kwargs["schedule"] is None
    assert mod_bf.dag.kwargs["max_active_runs"] == 1
    assert callable(mod_bf.DEFAULT_ARGS["on_failure_callback"])
    assert "start_date" in mod_bf.dag.kwargs["params"] and "end_date" in mod_bf.dag.kwargs["params"]


def test_dag_engine_executes_parallel_branches_and_fan_in() -> None:
    import threading

    barrier = threading.Barrier(2, timeout=2.0)

    def _root(_: dict) -> str:
        return "root_ok"

    def _branch(_: dict) -> str:
        # Ambas ramas deben llegar concurrentemente a la barrera; si fueran secuenciales daría BrokenBarrierError
        barrier.wait()
        return "branch_ok"

    def _sink(_: dict) -> str:
        return "sink_ok"

    tasks = [
        TaskNode("root", _root, retries=0, timeout_seconds=3.0),
        TaskNode("branch_a", _branch, upstream_ids=("root",), retries=0, timeout_seconds=3.0),
        TaskNode("branch_b", _branch, upstream_ids=("root",), retries=0, timeout_seconds=3.0),
        TaskNode("sink", _sink, upstream_ids=("branch_a", "branch_b"), retries=0, timeout_seconds=3.0),
    ]
    res = execute_dag("diamond_dag", "run_diamond", "2025-03-01", tasks, {})
    assert res.status == "SUCCESS"
    assert [t.task_id for t in res.task_results] == ["root", "branch_a", "branch_b", "sink"]
    assert all(t.status == "SUCCESS" for t in res.task_results)


def test_airflow_single_stage_persists_audit_dispatches_webhook_and_rust_parity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket
    import urllib.request
    import dataops_orchestration.security as sec_mod

    sent_webhooks: list[tuple[str, dict]] = []

    class _FakeResp:
        status = 200

        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    def _fake_open(self, req: urllib.request.Request, timeout: float = 5.0) -> _FakeResp:
        sent_webhooks.append((req.full_url, json.loads(req.data.decode("utf-8"))))
        return _FakeResp()

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", _fake_open)

    cfg = _make_cfg(tmp_path, alert_webhook_url="https://hooks.example.com/dataops")
    airflow_run_id = "scheduled__2025-03-01T06:00:00+00:00"
    res = run_single_stage(cfg, "metrics", "2025-03-01", run_id=airflow_run_id)

    assert res["audit_persisted"] is True
    assert res["webhook_delivered"] is True
    assert res["run_id"] == "scheduled__2025-03-01T06_00_00_00_00"
    assert len(sent_webhooks) == 1
    assert sent_webhooks[0][0] == "https://hooks.example.com/dataops"
    assert sent_webhooks[0][1]["alert_code"] == "HIGH_QUARANTINE_RATE"

    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        row = conn.execute(
            "SELECT trigger_type, status, rows_read, rows_valid FROM dag_run_audit WHERE run_id = ?",
            (res["run_id"],),
        ).fetchone()
    assert row == ("airflow", "SUCCESS", 7, 4)

    # Verificar paridad Rust vs fallback Python puro
    emails = ["  Ana@Example.COM ", "bob@retail.example"]
    csv_vals = ["=CMD|' /C calc'!A0", "-42.5", "  +SUM(A1:A2)", "ok"]
    rs_hashes = sec_mod.hash_pii_emails_batch(emails)
    rs_csv = sec_mod.sanitize_csv_values_batch(csv_vals)

    monkeypatch.setattr(sec_mod, "_hash_pii_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_hash_pii_email_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_batch_rs", None)
    monkeypatch.setattr(sec_mod, "_sanitize_csv_value_rs", None)

    assert sec_mod.rust_acceleration_status() == {"portfolio_fast_core": False}
    assert sec_mod.hash_pii_emails_batch(emails) == rs_hashes
    assert sec_mod.sanitize_csv_values_batch(csv_vals) == rs_csv


def test_validate_handles_none_bool_cells_and_callback_error_isolated(tmp_path: Path) -> None:
    from dataops_orchestration.tasks import task_validate_and_quarantine

    cfg = _make_cfg(tmp_path)
    ctx = {
        "config": cfg,
        "logical_date": "2025-03-01",
        "export_quarantine": True,
        "raw_rows": [
            {
                "order_id": None,
                "order_date": "2025-03-01",
                "customer_id": "CUST-1",
                "customer_email": "a@retail.example",
                "store_id": "STR-01",
                "region": "LATAM_SOUTH",
                "category": "home",
                "quantity": True,
                "unit_price": False,
                "discount_pct": None,
                "status": "completed",
                "notes": None,
            },
            {
                "order_id": "DO-OK-1",
                "order_date": "2025-03-01",
                "customer_id": "CUST-2",
                "customer_email": "b@retail.example",
                "store_id": "STR-01",
                "region": "LATAM_SOUTH",
                "category": "home",
                "quantity": 2,
                "unit_price": 50.0,
                "discount_pct": 10.0,
                "status": "completed",
                "notes": "ok",
            },
        ],
    }
    res = task_validate_and_quarantine(ctx)
    assert res["rows_valid"] == 1
    assert res["rows_quarantined"] == 1

    # Un fallo en on_failure_callback nunca debe abortar execute_dag ni impedir auditoría
    def _boom(_ctx: dict) -> None:
        raise RuntimeError("task boom")

    def _bad_cb(_tr) -> None:
        raise RuntimeError("webhook callback crash")

    dag_res = execute_dag(
        "cb_isolated",
        "run_cb",
        "2025-03-01",
        [TaskNode("failing_task", _boom, retries=0)],
        {},
        on_failure_callback=_bad_cb,
    )
    assert dag_res.status == "FAILED"
    assert dag_res.task_results[0].status == "FAILED"


def test_sla_breach_dispatches_webhook_and_validator_blocks_old_dbt_log_path(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket
    import time
    import urllib.request
    from dataops_orchestration.dataops_validator import validate_dataops_artifacts

    sent_codes: list[str] = []

    class _FakeResp:
        status = 200

        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

    def _fake_open(self, req: urllib.request.Request, timeout: float = 5.0) -> _FakeResp:
        sent_codes.append(json.loads(req.data.decode("utf-8"))["alert_code"])
        return _FakeResp()

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )
    monkeypatch.setattr(urllib.request.OpenerDirector, "open", _fake_open)

    cfg = _make_cfg(tmp_path, sla_seconds=0.01, alert_webhook_url="https://hooks.example.com/sla")
    summary = run_daily_dag(
        cfg,
        logical_date="2025-03-02",
        task_overrides={"extract_orders_batch": lambda c: (time.sleep(0.05), c.setdefault("raw_rows", []))[1]},
    )
    assert summary.sla_breached is True
    assert "SLA_BREACH" in sent_codes

    # Validador debe rechazar dbt run ... --log-path (incompatible con dbt 1.8+)
    bad_root = tmp_path / "bad_dag_repo"
    import shutil
    for sub in ("dags", "dbt", "sql", "scripts", "docs", ".github"):
        shutil.copytree(PROJECT_ROOT / sub, bad_root / sub)
    for f in ("compose.yaml", "Containerfile", "Containerfile.airflow", ".env.example"):
        shutil.copy2(PROJECT_ROOT / f, bad_root / f)
    dag_f = bad_root / "dags" / "retail_dataops_daily_dag.py"
    dag_f.write_text(
        dag_f.read_text(encoding="utf-8").replace("dbt --log-path", "dbt run --log-path"),
        encoding="utf-8",
    )
    val = validate_dataops_artifacts(bad_root)
    assert not val.passed
    assert any("--log-path" in e for e in val.errors)


def test_timeout_prevents_overlapping_retries_and_webhook_failure_is_recorded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket
    import urllib.error
    import urllib.request
    from dataops_orchestration.tasks import _NoRedirectHandler, dispatch_alert_webhook

    # 1. Tarea no cooperativa que sigue activa tras timeout NO debe reintentar solapadamente
    starts = {"n": 0}

    def stubborn_slow(_: dict) -> None:
        starts["n"] += 1
        time.sleep(0.35)

    res = execute_dag(
        "no_overlap_dag",
        "run_no_overlap",
        "2025-03-01",
        [TaskNode("stubborn", stubborn_slow, retries=3, retry_backoff_ms=0, timeout_seconds=0.05)],
        {},
    )
    assert res.status == "FAILED"
    assert res.task_results[0].attempts == 1
    assert starts["n"] == 1
    assert "solapamiento" in res.task_results[0].error_message

    # 2. Tarea cooperativa que respeta _task_cancel_event sí puede reintentar limpiamente sin solaparse
    coop_calls = {"n": 0}

    def coop_task(ctx: dict) -> str:
        coop_calls["n"] += 1
        if coop_calls["n"] == 1:
            cancel_ev = ctx["_task_cancel_event"]
            cancel_ev.wait(timeout=0.5)
            return "cancelled"
        return "ok"

    res_coop = execute_dag(
        "coop_dag",
        "run_coop",
        "2025-03-01",
        [TaskNode("coop", coop_task, retries=1, retry_backoff_ms=0, timeout_seconds=0.04)],
        {},
    )
    assert res_coop.status == "SUCCESS"
    assert res_coop.task_results[0].attempts == 2

    # 3. _NoRedirectHandler bloquea redirecciones 302 hacia destinos no validados
    handler = _NoRedirectHandler()
    req = urllib.request.Request("https://hooks.example.com/alert", method="POST")
    with pytest.raises(urllib.error.HTTPError, match="Redirección HTTP 302 bloqueada"):
        handler.redirect_request(req, None, 302, "Found", {}, "http://169.254.169.254/latest")

    # 4. Fallo de entrega de webhook queda registrado explícitamente (webhook_delivered=False + WEBHOOK_DELIVERY_FAILED)
    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda host, port, type=0: [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )

    def _fail_open(self, _req, timeout: float = 5.0):
        raise urllib.error.URLError("connection refused")

    monkeypatch.setattr(urllib.request.OpenerDirector, "open", _fail_open)
    assert dispatch_alert_webhook("https://hooks.example.com/fail", {"x": 1}) is False

    cfg = _make_cfg(tmp_path, alert_webhook_url="https://hooks.example.com/fail")
    stage_res = run_single_stage(cfg, "metrics", "2025-03-01", run_id="run_wh_fail")
    assert stage_res["webhook_delivered"] is False
    assert any("WEBHOOK_DELIVERY_FAILED" in a for a in stage_res["alerts_emitted"])
    with closing(sqlite3.connect(cfg.local_db_path)) as conn:
        codes = {
            r[0]
            for r in conn.execute("SELECT alert_code FROM sla_alerts WHERE run_id = 'run_wh_fail'").fetchall()
        }
    assert {"HIGH_QUARANTINE_RATE", "WEBHOOK_DELIVERY_FAILED"}.issubset(codes)


def _isolated_non_cooperative_sleep_task(ctx: dict) -> str:
    """Tarea top-level (picklable para spawn) que ignora cancelación cooperativa y duerme tras registrar su PID."""
    import os

    Path(ctx["started_file"]).write_text(str(os.getpid()), encoding="utf-8")
    time.sleep(5.0)
    Path(ctx["side_effect_file"]).write_text("LATE_SIDE_EFFECT", encoding="utf-8")
    return "should_never_finish"


def _isolated_fast_success_task(ctx: dict) -> str:
    ctx["isolated_marker"] = "propagated"
    return "isolated_ok"


def _is_pid_running(pid: int) -> bool:
    import os

    if os.name == "nt":
        import ctypes

        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong(0)
            if kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)) == 0:
                return False
            return exit_code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def test_cooperative_cancel_and_isolated_process_forcible_timeout_termination(tmp_path: Path) -> None:
    """Verifica cancelación cooperativa en hilo y terminación forzada real en subproceso aislado (spawn)."""
    import os

    # (a) Cancelación cooperativa en hilo respeta _task_cancel_event y evita efectos tardíos
    coop_side_effect = tmp_path / "coop_side_effect.txt"
    coop_cancelled = {"seen": False}

    def _cooperative_task(ctx: dict) -> str:
        cancel_ev = ctx["_task_cancel_event"]
        if cancel_ev.wait(timeout=2.0):
            coop_cancelled["seen"] = True
            return "aborted_cleanly"
        coop_side_effect.write_text("SHOULD_NOT_WRITE", encoding="utf-8")
        return "done"

    res_coop = execute_dag(
        "coop_cancel_dag",
        "run_coop_cancel",
        "2025-03-01",
        [TaskNode("coop_t", _cooperative_task, retries=0, timeout_seconds=0.05, isolate_process=False)],
        {},
    )
    assert res_coop.status == "FAILED"
    assert "TaskTimeoutError" in res_coop.task_results[0].error_message
    assert coop_cancelled["seen"] is True
    assert not coop_side_effect.exists()

    # (b) isolate_process=True termina forzosamente una tarea no cooperativa al vencer timeout (sin trabajo residual)
    started_file = tmp_path / "proc_started.pid"
    side_effect_file = tmp_path / "proc_side_effect.txt"
    res_iso = execute_dag(
        "isolated_timeout_dag",
        "run_iso_timeout",
        "2025-03-01",
        [
            TaskNode(
                "stubborn_isolated",
                _isolated_non_cooperative_sleep_task,
                retries=0,
                timeout_seconds=0.35,
                isolate_process=True,
            )
        ],
        {"started_file": str(started_file), "side_effect_file": str(side_effect_file)},
    )
    assert res_iso.status == "FAILED"
    assert res_iso.task_results[0].attempts == 1
    assert "TaskTimeoutError" in res_iso.task_results[0].error_message
    assert "terminada forzosamente" in res_iso.task_results[0].error_message
    assert started_file.exists(), "El subproceso aislado debía haber iniciado antes del timeout"
    child_pid = int(started_file.read_text(encoding="utf-8").strip())
    assert child_pid != os.getpid()
    assert not _is_pid_running(child_pid)
    time.sleep(0.25)
    assert not side_effect_file.exists()

    # (c) isolate_process=True en camino feliz devuelve output y propaga actualizaciones al contexto
    ctx_ok: dict = {}
    res_ok = execute_dag(
        "isolated_ok_dag",
        "run_iso_ok",
        "2025-03-01",
        [TaskNode("fast_iso", _isolated_fast_success_task, retries=0, timeout_seconds=5.0, isolate_process=True)],
        ctx_ok,
    )
    assert res_ok.status == "SUCCESS"
    assert res_ok.task_results[0].output == "isolated_ok"
    assert ctx_ok["isolated_marker"] == "propagated"


