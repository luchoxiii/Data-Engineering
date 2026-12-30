"""Pruebas end-to-end de la Plataforma Empresarial: Medallion, late events, idempotencia, SLO, FinOps y WORM."""

from __future__ import annotations

import json
import shutil
import sqlite3
from contextlib import closing
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from enterprise_platform.config import PROJECT_ROOT, PlatformConfig
from enterprise_platform.governance_obs import query_serving_kpis, query_silver_customers
from enterprise_platform.ingestion import ingest_and_clean
from enterprise_platform.pipeline import main as cli_main, run_enterprise_platform
from enterprise_platform.validator import validate_platform_stack


def _make_cfg(tmp_path: Path, *, max_err: float = 0.05, mode: str = "local") -> PlatformConfig:
    return PlatformConfig(
        platform_env="dev",
        execution_mode=mode,
        default_serving_role="analyst",
        lakehouse_dir=tmp_path / "lakehouse",
        serving_db_path=tmp_path / "warehouse" / "platform.db",
        reports_dir=tmp_path / "reports",
        cloud_bucket="enterprise-platform-lakehouse-15",
        cloud_region="us-east-1",
        slo_max_error_rate=max_err,
        slo_max_freshness_seconds=300,
        project_root=PROJECT_ROOT,
        log_level="INFO",
    )


def test_platform_stack_validation_passes_on_real_repo() -> None:
    report = validate_platform_stack(PROJECT_ROOT)
    assert report.passed is True
    assert report.issues == []
    assert "terraform_lakehouse_kms_tls_hardened" in report.checks_passed
    assert "airflow_dag_ast_and_guardrails_valid" in report.checks_passed
    assert "dbt_env_var_and_v111_data_tests_valid" in report.checks_passed
    assert "compose_owasp_a05_hardened" in report.checks_passed


def test_platform_stack_validation_catches_insecure_compose(tmp_path: Path) -> None:
    dest = tmp_path / "repo"
    for item in ("terraform", "dags", "dbt", "scripts", "docs", "src", "Containerfile", "compose.yaml"):
        src = PROJECT_ROOT / item
        dst = dest / item
        if src.is_dir():
            shutil.copytree(src, dst)
        else:
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src, dst)

    compose = dest / "compose.yaml"
    compose.write_text(compose.read_text(encoding="utf-8").replace("postgres:16.6-alpine", "postgres:latest"), encoding="utf-8")
    report = validate_platform_stack(dest)
    assert report.passed is False
    assert any("compose.yaml" in issue for issue in report.issues)


def test_end_to_end_medallion_parquet_reconciliation_and_finops(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    summary = run_enterprise_platform(cfg, batch_rows=60, stream_events=40, serving_role="analyst")

    assert summary.bronze_count == 100
    assert summary.duplicates_removed == 1
    assert summary.dlq_count == 0
    assert summary.late_events_accepted >= 1
    assert summary.quality_slo.dq_passed is True
    assert summary.quality_slo.slo_status == "HEALTHY"
    assert summary.lakehouse.reconciliation_delta == 0.0
    assert summary.finops.estimated_monthly_usd > 0

    # Verificar lectura real de los 3 niveles Parquet
    assert pq.read_table(summary.lakehouse.bronze_parquet_path).num_rows == 100
    assert pq.read_table(summary.lakehouse.silver_parquet_path).num_rows == summary.silver_count
    assert pq.read_table(summary.lakehouse.gold_parquet_path).num_rows == summary.lakehouse.gold_kpis_rows

    # Serving RBAC con rol mínimo analyst funciona y mantiene PII enmascarada
    kpis = query_serving_kpis(cfg.serving_db_path, role="analyst")
    assert len(kpis) > 0
    customers = query_silver_customers(cfg.serving_db_path, role="analyst")
    assert all("***@" in c["customer_email_masked"] for c in customers)


def test_idempotency_and_older_event_does_not_overwrite_newer_order(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path)
    now = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc)
    newer = [
        {
            "event_id": "evt-002",
            "order_id": "ORD-IDEM-1",
            "event_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": "LATAM",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 2,
            "unit_price": "50.00",
            "discount_amount": "0.00",
            "customer_email": "alice@example.com",
            "notes": "newer version",
            "ingestion_source": "batch",
            "partition_id": 0,
        }
    ]
    older = [
        {
            **newer[0],
            "event_id": "evt-001",
            "event_timestamp": (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "unit_price": "10.00",
            "notes": "older stale replay",
        }
    ]

    run_enterprise_platform(cfg, custom_batch=newer, custom_stream=[])
    # Re-ejecutar con evento más antiguo no debe sobrescribir ni duplicar
    summary2 = run_enterprise_platform(cfg, custom_batch=older, custom_stream=[])
    assert summary2.lakehouse.silver_rows_persisted == 1
    assert summary2.lakehouse.reconciliation_delta == 0.0
    kpis = query_serving_kpis(cfg.serving_db_path, role="analyst")
    assert kpis[0]["gross_revenue"] == 100.0


def test_currency_segregation_and_dlq_contract_rules(tmp_path: Path) -> None:
    now = datetime(2026, 5, 10, 15, 0, 0, tzinfo=timezone.utc)
    # Dos eventos en la misma ventana y región pero distinta moneda -> NO deben sumarse juntos
    stream = [
        {
            "event_id": "s-usd",
            "order_id": "ORD-USD-1",
            "event_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "region": "EMEA",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "100.00",
            "discount_amount": "0.00",
            "customer_email": "u1@example.com",
            "notes": "ok usd",
            "ingestion_source": "stream",
            "partition_id": 0,
        },
        {
            "event_id": "s-eur",
            "order_id": "ORD-EUR-1",
            "event_timestamp": (now - timedelta(hours=3)).astimezone(timezone(timedelta(hours=-3))).isoformat(),
            "region": "EMEA",
            "currency": "EUR",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "80.00",
            "discount_amount": "0.00",
            "customer_email": "u2@example.com",
            "notes": "ok eur",
            "ingestion_source": "stream",
            "partition_id": 1,
        },
    ]
    # Registros inválidos que deben ir a DLQ: precio sub-centavo, descuento vacío, overflow, evento muy viejo
    bad_batch = [
        {**stream[0], "event_id": "b-subcent", "order_id": "ORD-BAD-1", "unit_price": "0.004", "ingestion_source": "batch"},
        {**stream[0], "event_id": "b-emptydisc", "order_id": "ORD-BAD-2", "discount_amount": "", "ingestion_source": "batch"},
        {**stream[0], "event_id": "b-overflow", "order_id": "ORD-BAD-3", "quantity": 2, "unit_price": "600000000000.00", "ingestion_source": "batch"},
    ]
    res = ingest_and_clean(bad_batch, stream)
    reasons = {d.reason for d in res.dlq_records}
    assert "non_positive_or_subcent_price" in reasons
    assert "missing_discount_explicit_value" in reasons
    assert "invalid_or_overflow_net_amount" in reasons
    assert len(res.silver_events) == 1  # s-eur era 3h viejo -> fuera de tolerancia late watermark

    # Verificar que USD y EUR dentro de la misma ventana quedan en filas separadas
    stream_same_win = [
        stream[0],
        {**stream[1], "event_timestamp": now.strftime("%Y-%m-%dT%H:%M:%SZ")},
    ]
    cfg = _make_cfg(tmp_path)
    summary = run_enterprise_platform(cfg, custom_batch=[], custom_stream=stream_same_win)
    assert summary.lakehouse.stream_windows_rows == 2


def test_worm_audit_table_and_slo_breach_alert(tmp_path: Path) -> None:
    cfg = _make_cfg(tmp_path, max_err=0.05)
    now = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    bad_records = [
        {
            "event_id": "bad-1",
            "order_id": "ORD-BAD",
            "event_timestamp": now,
            "region": "INVALID_REGION",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "10.00",
            "discount_amount": "0.00",
            "customer_email": "x@example.com",
            "notes": "",
            "ingestion_source": "batch",
        }
    ]
    summary = run_enterprise_platform(cfg, custom_batch=bad_records, custom_stream=[])
    assert summary.quality_slo.dq_passed is False
    assert summary.quality_slo.slo_status == "BREACHED"
    assert len(summary.quality_slo.alerts) == 1

    with closing(sqlite3.connect(str(cfg.serving_db_path))) as conn:
        alerts = conn.execute("SELECT COUNT(*) FROM slo_alerts WHERE run_id = ?", (summary.run_id,)).fetchone()[0]
        assert alerts == 1
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("UPDATE platform_runs SET slo_status = 'HEALTHY' WHERE run_id = ?", (summary.run_id,))
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("DELETE FROM platform_runs WHERE run_id = ?", (summary.run_id,))


def test_cli_validate_and_run_json(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("LAKEHOUSE_DIR", str(tmp_path / "lh"))
    monkeypatch.setenv("SERVING_DB_PATH", str(tmp_path / "wh" / "plat.db"))
    monkeypatch.setenv("REPORTS_DIR", str(tmp_path / "rep"))

    rc_val = cli_main(["--validate-platform", "--json-summary"])
    assert rc_val == 0
    assert json.loads(capsys.readouterr().out)["passed"] is True

    rc_run = cli_main(["--batch-rows", "20", "--stream-events", "15", "--role", "engineer", "--finops-report", "--json-summary"])
    assert rc_run == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["quality_slo"]["slo_status"] == "HEALTHY"
    assert payload["serving_role"] == "engineer"


def test_audit_fixes_watermark_special_decimals_parquet_serving_parity_int_qty_slo_and_windows(
    tmp_path: Path,
) -> None:
    from enterprise_platform.governance_obs import evaluate_quality_and_slo

    ref_now = datetime(2026, 5, 10, 12, 0, 0, tzinfo=timezone.utc)
    valid_ts = ref_now.strftime("%Y-%m-%dT%H:%M:%SZ")

    # 1. Evento inválido de 2099 NO debe contaminar el watermark ni enviar evento válido de 2026 a DLQ
    stream_mixed = [
        {
            "event_id": "s-bad-2099",
            "order_id": "ORD-2099",
            "event_timestamp": "2099-01-01T00:00:00Z",
            "region": "INVALID_REGION",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "10.00",
            "discount_amount": "0.00",
            "customer_email": "bad@example.com",
            "notes": "",
            "ingestion_source": "stream",
        },
        {
            "event_id": "s-future-valid-fields",
            "order_id": "ORD-FUTURE",
            "event_timestamp": "2099-01-01T00:00:00Z",
            "region": "LATAM",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "10.00",
            "discount_amount": "0.00",
            "customer_email": "fut@example.com",
            "notes": "",
            "ingestion_source": "stream",
        },
        {
            "event_id": "s-good-2026",
            "order_id": "ORD-2026-OK",
            "event_timestamp": valid_ts,
            "region": "LATAM",
            "currency": "USD",
            "channel": "web",
            "status": "COMPLETED",
            "quantity": 2,
            "unit_price": "15.00",
            "discount_amount": "0.00",
            "customer_email": "good@example.com",
            "notes": "",
            "ingestion_source": "stream",
        },
    ]
    res_wm = ingest_and_clean([], stream_mixed, reference_now_utc=ref_now)
    assert [e.order_id for e in res_wm.silver_events] == ["ORD-2026-OK"]
    assert res_wm.watermark_utc.startswith("2026-05-10")
    assert any(d.reason == "future_timestamp_beyond_clock_skew" for d in res_wm.dlq_records)

    # 2. Valores decimales especiales (NaN, Infinity, 1e999) y cantidades fraccionarias (1.9) van a DLQ sin excepción
    special_bad = [
        {**stream_mixed[2], "event_id": "b-nan", "order_id": "O-NAN", "unit_price": "NaN", "ingestion_source": "batch"},
        {**stream_mixed[2], "event_id": "b-inf", "order_id": "O-INF", "unit_price": "Infinity", "ingestion_source": "batch"},
        {**stream_mixed[2], "event_id": "b-huge", "order_id": "O-HUGE", "unit_price": "1e999", "ingestion_source": "batch"},
        {**stream_mixed[2], "event_id": "b-frac", "order_id": "O-FRAC", "quantity": 1.9, "ingestion_source": "batch"},
        {**stream_mixed[2], "event_id": "b-bool", "order_id": "O-BOOL", "quantity": True, "ingestion_source": "batch"},
    ]
    res_sp = ingest_and_clean(special_bad, [], reference_now_utc=ref_now)
    assert res_sp.silver_events == []
    assert len(res_sp.dlq_records) == 5
    reasons = {d.reason for d in res_sp.dlq_records}
    assert "non_finite_or_overflow_decimal" in reasons
    assert "non_integer_quantity" in reasons

    # 3 & 6. Paridad Parquet vs SQLite Serving Y acumulación de ventanas stream entre dos lotes distintos
    cfg = _make_cfg(tmp_path / "parity")
    now_iso = datetime.now(timezone.utc).replace(second=10, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    batch_1 = [{**stream_mixed[2], "event_id": "s-win-1", "order_id": "ORD-W1", "event_timestamp": now_iso, "quantity": 1, "unit_price": "10.00"}]
    batch_2 = [{**stream_mixed[2], "event_id": "s-win-2", "order_id": "ORD-W2", "event_timestamp": now_iso, "quantity": 1, "unit_price": "10.00"}]

    run_enterprise_platform(cfg, custom_batch=[], custom_stream=batch_1)
    s2 = run_enterprise_platform(cfg, custom_batch=[], custom_stream=batch_2)

    assert s2.lakehouse.silver_rows_persisted == 2
    assert s2.lakehouse.reconciliation_delta == 0.0
    silver_pq = pq.read_table(s2.lakehouse.silver_parquet_path).to_pylist()
    gold_pq = pq.read_table(s2.lakehouse.gold_parquet_path).to_pylist()
    assert len(silver_pq) == 2
    assert gold_pq[0]["gross_revenue"] == 20.0

    with closing(sqlite3.connect(str(cfg.serving_db_path))) as conn:
        win_row = conn.execute("SELECT events_count, total_amount FROM stream_window_metrics").fetchone()
    assert win_row == (2, 20.0)

    # 5. SLO evalúa latencias por evento individual y dispara BREACHED cuando p95 > slo_max_p95_latency_ms
    strict_cfg = PlatformConfig(
        "dev", "local", "analyst", tmp_path / "l", tmp_path / "d.db", tmp_path / "r",
        "enterprise-platform-lakehouse-15", "us-east-1", 0.05, 300, PROJECT_ROOT,
        slo_max_p95_latency_ms=1.0,
    )
    slo_breach = evaluate_quality_and_slo(strict_cfg, res_wm, s2.lakehouse, [0.2, 0.5, 2.5, 5.0])
    assert slo_breach.slo_status == "BREACHED"
    assert any("latencia p95" in a for a in slo_breach.alerts)


def test_audit_round2_invalid_partition_no_data_explicit_schema_and_concurrent_writes(
    tmp_path: Path,
) -> None:
    import concurrent.futures
    from enterprise_platform.lakehouse import write_parquet_atomic

    now_iso = datetime.now(timezone.utc).replace(microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    valid_rec = {
        "event_id": "e-ok",
        "order_id": "ORD-P-OK",
        "event_timestamp": now_iso,
        "region": "LATAM",
        "currency": "USD",
        "channel": "web",
        "status": "COMPLETED",
        "quantity": 1,
        "unit_price": "20.00",
        "discount_amount": "0.00",
        "customer_email": "ok@example.com",
        "notes": "ok",
        "ingestion_source": "batch",
        "partition_id": 2,
    }

    # 1. Partición inválida ("bad", None, 1.9, -1) va a DLQ sin interrumpir el lote válido
    batch_parts = [
        valid_rec,
        {**valid_rec, "event_id": "e-p1", "order_id": "ORD-P1", "partition_id": "bad"},
        {**valid_rec, "event_id": "e-p2", "order_id": "ORD-P2", "partition_id": None},
        {**valid_rec, "event_id": "e-p3", "order_id": "ORD-P3", "partition_id": 1.9},
        {**valid_rec, "event_id": "e-p4", "order_id": "ORD-P4", "partition_id": -1},
    ]
    res_p = ingest_and_clean(batch_parts, [])
    assert [e.order_id for e in res_p.silver_events] == ["ORD-P-OK"]
    assert len(res_p.dlq_records) == 4
    assert all(d.reason == "invalid_partition_id" for d in res_p.dlq_records)

    # 2. Entrada vacía NO es saludable -> slo_status == "NO_DATA", dq_passed is False
    cfg_empty = _make_cfg(tmp_path / "empty_in")
    empty_sum = run_enterprise_platform(cfg_empty, custom_batch=[], custom_stream=[])
    assert empty_sum.quality_slo.dq_passed is False
    assert empty_sum.quality_slo.slo_status == "NO_DATA"
    assert empty_sum.quality_slo.completeness_ratio == 0.0

    # 3. Esquema vacío explícito obligatorio (sin empty_placeholder)
    with pytest.raises(ValueError, match="schema Arrow explícito"):
        write_parquet_atomic([], tmp_path / "no_schema.parquet", schema=None)
    # Los archivos Parquet vacíos del run vacío conservan los contratos reales de cada capa
    assert "order_id" in pq.read_table(empty_sum.lakehouse.silver_parquet_path).column_names
    assert "gross_revenue" in pq.read_table(empty_sum.lakehouse.gold_parquet_path).column_names

    # 4. Escrituras simultáneas coordinadas sin colisión de temporales ni corrupción Parquet
    cfg_conc = _make_cfg(tmp_path / "conc_run")

    def _run_worker(i: int) -> int:
        rec = {
            **valid_rec,
            "event_id": f"e-conc-{i}",
            "order_id": f"ORD-CONC-{i:03d}",
            "unit_price": "10.00",
        }
        s = run_enterprise_platform(cfg_conc, custom_batch=[rec], custom_stream=[])
        return s.lakehouse.commit_version

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
        versions = sorted(pool.map(_run_worker, range(5)))
    assert versions == [1, 2, 3, 4, 5]
    assert pq.read_table(cfg_conc.lakehouse_dir / "silver" / "orders_clean.parquet").num_rows == 5
    assert pq.read_table(cfg_conc.lakehouse_dir / "gold" / "mart_platform_kpis.parquet").to_pylist()[0]["gross_revenue"] == 50.0


def test_audit_round3_subsecond_precision_int64_partition_missing_event_id_bronze_idempotency_and_mp_lock(
    tmp_path: Path,
) -> None:
    import subprocess
    import sys
    import time

    base_dt = datetime.now(timezone.utc).replace(microsecond=0)
    ts_900 = base_dt.replace(microsecond=900_000).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    ts_100 = base_dt.replace(microsecond=100_000).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    base_rec = {
        "order_id": "ORD-PREC-1",
        "region": "LATAM",
        "currency": "USD",
        "channel": "web",
        "status": "COMPLETED",
        "quantity": 1,
        "unit_price": "10.00",
        "discount_amount": "0.00",
        "customer_email": "prec@example.com",
        "notes": "prec",
        "ingestion_source": "batch",
        "partition_id": 0,
    }
    rec_a = {**base_rec, "event_id": "A", "event_timestamp": ts_900, "unit_price": "99.00"}
    rec_z = {**base_rec, "event_id": "Z", "event_timestamp": ts_100, "unit_price": "11.00"}

    # 1. Precisión sub-segundo preservada entre lotes: A (.900s) vence a Z (.100s) tanto en un lote como en dos lotes
    cfg_1b = _make_cfg(tmp_path / "one_batch")
    run_enterprise_platform(cfg_1b, custom_batch=[rec_a, rec_z], custom_stream=[])
    cfg_2b = _make_cfg(tmp_path / "two_batches")
    run_enterprise_platform(cfg_2b, custom_batch=[rec_a], custom_stream=[])
    run_enterprise_platform(cfg_2b, custom_batch=[rec_z], custom_stream=[])

    s_1b = pq.read_table(cfg_1b.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()
    s_2b = pq.read_table(cfg_2b.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()
    assert s_1b[0]["event_id"] == "A"
    assert s_2b[0]["event_id"] == "A"
    assert s_2b[0]["net_amount"] == 99.0

    # 2 & 3. Partición 2**63 (fuera de int64 SQLite) y event_id ausente van a DLQ sin fallar persistencia
    bad_recs = [
        {**rec_a, "event_id": "P-BIG", "order_id": "ORD-PBIG", "partition_id": 2**63},
        {**base_rec, "order_id": "ORD-NOID", "event_timestamp": ts_900},
    ]
    res_bad = ingest_and_clean(bad_recs, [])
    assert res_bad.silver_events == []
    assert {d.reason for d in res_bad.dlq_records} == {"invalid_partition_id", "missing_event_id"}

    # 4. Bronze idempotente ante reintento del mismo evento (dos ejecuciones -> 1 fila Bronze y 1 Silver)
    cfg_idem = _make_cfg(tmp_path / "bronze_idem")
    run_enterprise_platform(cfg_idem, custom_batch=[rec_a], custom_stream=[])
    run_enterprise_platform(cfg_idem, custom_batch=[rec_a], custom_stream=[])
    assert pq.read_table(cfg_idem.lakehouse_dir / "bronze" / "orders_raw.parquet").num_rows == 1
    assert pq.read_table(cfg_idem.lakehouse_dir / "silver" / "orders_clean.parquet").num_rows == 1

    # 5. Lock exclusivo entre DOS PROCESOS reales: B espera a A aunque stale_seconds=0.05 y A tarde 0.35s
    lock_dir = tmp_path / "mp_lh_lock"
    lock_dir.mkdir()
    ev_log = tmp_path / "mp_lh.log"
    worker = (
        "import sys, time\n"
        "from pathlib import Path\n"
        "from enterprise_platform.lakehouse import _lakehouse_commit_lock\n"
        "d, logf, tag, hold = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3], float(sys.argv[4])\n"
        "with _lakehouse_commit_lock(d, timeout_seconds=10.0, stale_seconds=0.05):\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:enter\\n')\n"
        "    time.sleep(hold)\n"
        "    with logf.open('a', encoding='utf-8') as f:\n"
        "        f.write(f'{tag}:exit\\n')\n"
    )
    pa_proc = subprocess.Popen([sys.executable, "-c", worker, str(lock_dir), str(ev_log), "A", "0.35"])
    pb_proc: subprocess.Popen[bytes] | None = None
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if ev_log.exists() and "A:enter" in ev_log.read_text(encoding="utf-8"):
                break
            time.sleep(0.01)
        time.sleep(0.08)
        pb_proc = subprocess.Popen([sys.executable, "-c", worker, str(lock_dir), str(ev_log), "B", "0.05"])
        assert pa_proc.wait(timeout=10) == 0
        assert pb_proc.wait(timeout=10) == 0
    finally:
        if pa_proc.poll() is None:
            pa_proc.kill()
            pa_proc.wait(timeout=5)
        if pb_proc is not None and pb_proc.poll() is None:
            pb_proc.kill()
            pb_proc.wait(timeout=5)
    assert [ln.strip() for ln in ev_log.read_text(encoding="utf-8").splitlines() if ln.strip()] == [
        "A:enter",
        "A:exit",
        "B:enter",
        "B:exit",
    ]


def test_audit_round4_cross_batch_tie_legacy_timestamp_migration_and_stable_late_flag(
    tmp_path: Path,
) -> None:
    from enterprise_platform.lakehouse import _open_serving_db

    base_dt = datetime.now(timezone.utc).replace(microsecond=0)
    ts_iso = base_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    base_rec = {
        "event_id": "SAME-EVT",
        "order_id": "ORD-TIE-X",
        "event_timestamp": ts_iso,
        "region": "LATAM",
        "currency": "USD",
        "channel": "web",
        "status": "COMPLETED",
        "unit_price": "10.00",
        "discount_amount": "0.00",
        "customer_email": "tie@example.com",
        "notes": "tie",
        "ingestion_source": "batch",
        "partition_id": 0,
    }
    r_q1 = {**base_rec, "quantity": 1}
    r_q2 = {**base_rec, "quantity": 2}

    # 1. Desempate idéntico en un lote y en dos lotes en CUALQUIER orden (1->2 y 2->1)
    cfg_1 = _make_cfg(tmp_path / "tie_1b")
    run_enterprise_platform(cfg_1, custom_batch=[r_q1, r_q2], custom_stream=[])
    cfg_12 = _make_cfg(tmp_path / "tie_12")
    run_enterprise_platform(cfg_12, custom_batch=[r_q1], custom_stream=[])
    run_enterprise_platform(cfg_12, custom_batch=[r_q2], custom_stream=[])
    cfg_21 = _make_cfg(tmp_path / "tie_21")
    run_enterprise_platform(cfg_21, custom_batch=[r_q2], custom_stream=[])
    run_enterprise_platform(cfg_21, custom_batch=[r_q1], custom_stream=[])

    q_1 = pq.read_table(cfg_1.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()[0]["quantity"]
    q_12 = pq.read_table(cfg_12.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()[0]["quantity"]
    q_21 = pq.read_table(cfg_21.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()[0]["quantity"]
    assert q_1 == q_12 == q_21

    # 2. Migración de timestamps heredados sin microsegundos ('2026-01-01T12:00:00Z' < '.900000Z')
    cfg_leg = _make_cfg(tmp_path / "legacy_ts")
    with closing(_open_serving_db(cfg_leg.serving_db_path)) as conn:
        conn.execute(
            """
            INSERT INTO silver_orders (
                order_id, event_id, event_timestamp_utc, event_date, window_start_utc,
                region, currency, channel, status, quantity, unit_price, discount_amount,
                net_amount, customer_id_hash, customer_email_masked, ingestion_source,
                partition_id, is_late_event, payload_sha256
            ) VALUES (
                'ORD-LEG-1', 'E-OLD', '2026-01-01T12:00:00Z', '2026-01-01', '2026-01-01T12:00:00Z',
                'LATAM', 'USD', 'web', 'COMPLETED', 1, 10.0, 0.0, 10.0,
                'h', 'a***@b.com', 'batch', 0, 0, 'oldsha'
            )
            """
        )
        conn.commit()
    newer_leg = {
        **base_rec,
        "event_id": "E-NEW",
        "order_id": "ORD-LEG-1",
        "event_timestamp": "2026-01-01T12:00:00.900000Z",
        "quantity": 5,
    }
    run_enterprise_platform(cfg_leg, custom_batch=[newer_leg], custom_stream=[])
    leg_row = pq.read_table(cfg_leg.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()[0]
    assert leg_row["event_id"] == "E-NEW"
    assert leg_row["quantity"] == 5

    # 3. Indicador is_late_event se mantiene estable (1) al repetir el mismo evento solo en un lote posterior
    cfg_late = _make_cfg(tmp_path / "late_stable")
    t_now = datetime.now(timezone.utc).replace(microsecond=0)
    ev_recent = {
        **base_rec,
        "event_id": "S-REC",
        "order_id": "ORD-S-REC",
        "event_timestamp": t_now.strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "quantity": 1,
        "ingestion_source": "stream",
    }
    ev_late = {
        **base_rec,
        "event_id": "S-LATE",
        "order_id": "ORD-S-LATE",
        "event_timestamp": (t_now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
        "quantity": 1,
        "ingestion_source": "stream",
    }
    run_enterprise_platform(cfg_late, custom_batch=[], custom_stream=[ev_recent, ev_late])
    # Repetir ev_late solo -> watermark persistente y no-overwrite conservan is_late_event == True
    run_enterprise_platform(cfg_late, custom_batch=[], custom_stream=[ev_late])
    rows_late = {
        r["order_id"]: r["is_late_event"]
        for r in pq.read_table(cfg_late.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()
    }
    assert rows_late["ORD-S-LATE"] is True


def test_audit_round5_batch_only_run_does_not_initialize_stream_watermark_from_wall_clock(
    tmp_path: Path,
) -> None:
    from enterprise_platform.lakehouse import load_persisted_watermark

    ref_now = datetime.now(timezone.utc).replace(microsecond=0)
    batch_ts = (ref_now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    hist_stream_ts = (ref_now - timedelta(hours=2)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    batch_rec = {
        "event_id": "evt-batch-only-1",
        "order_id": "ORD-BATCH-ONLY-1",
        "event_timestamp": batch_ts,
        "region": "LATAM",
        "currency": "USD",
        "channel": "web",
        "status": "COMPLETED",
        "quantity": 1,
        "unit_price": "25.00",
        "discount_amount": "0.00",
        "customer_email": "batch@example.com",
        "notes": "batch only load",
        "ingestion_source": "batch",
        "partition_id": 0,
    }
    hist_stream_rec = {
        "event_id": "evt-stream-hist-1",
        "order_id": "ORD-STREAM-HIST-1",
        "event_timestamp": hist_stream_ts,
        "region": "NA",
        "currency": "USD",
        "channel": "mobile",
        "status": "COMPLETED",
        "quantity": 2,
        "unit_price": "40.00",
        "discount_amount": "0.00",
        "customer_email": "stream@example.com",
        "notes": "first historical stream event",
        "ingestion_source": "stream",
        "partition_id": 1,
    }

    # 1. Prueba directa de ingest_and_clean: carga solo batch deja stream_watermark_utc en None
    res_batch = ingest_and_clean([batch_rec], [], reference_now_utc=ref_now)
    assert res_batch.stream_watermark_utc is None
    assert res_batch.watermark_utc is None
    assert res_batch.batch_watermark_utc == batch_ts

    # Luego llega un evento de streaming histórico (2h antes del reloj de pared) -> aceptado con is_late_event=False
    res_stream = ingest_and_clean(
        [],
        [hist_stream_rec],
        reference_now_utc=ref_now,
        persisted_watermark_utc=res_batch.stream_watermark_utc,
        persisted_batch_watermark_utc=res_batch.batch_watermark_utc,
    )
    assert res_stream.dlq_records == []
    assert len(res_stream.silver_events) == 1
    assert res_stream.silver_events[0].is_late_event is False
    assert res_stream.stream_watermark_utc == hist_stream_ts
    assert res_stream.batch_watermark_utc == batch_ts

    # 2. Prueba end-to-end con persistencia SQLite/Parquet: batch primero, luego stream histórico
    cfg = _make_cfg(tmp_path / "batch_then_stream")
    sum_batch = run_enterprise_platform(cfg, custom_batch=[batch_rec], custom_stream=[])
    assert sum_batch.stream_watermark_utc is None
    assert sum_batch.watermark_utc is None
    assert sum_batch.batch_watermark_utc == batch_ts
    assert load_persisted_watermark(cfg.serving_db_path, stream_name="orders_stream") is None
    assert load_persisted_watermark(cfg.serving_db_path, stream_name="orders_batch") == batch_ts

    sum_stream = run_enterprise_platform(cfg, custom_batch=[], custom_stream=[hist_stream_rec])
    assert sum_stream.dlq_count == 0
    assert sum_stream.late_events_accepted == 0
    assert sum_stream.stream_watermark_utc == hist_stream_ts
    assert load_persisted_watermark(cfg.serving_db_path, stream_name="orders_stream") == hist_stream_ts
    silver_by_id = {
        r["order_id"]: r
        for r in pq.read_table(cfg.lakehouse_dir / "silver" / "orders_clean.parquet").to_pylist()
    }
    assert silver_by_id["ORD-STREAM-HIST-1"]["is_late_event"] is False





