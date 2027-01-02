"""Pruebas funcionales del simulador Snowflake ELT: COPY INTO manifest, ON_ERROR='CONTINUE', Stream CDC offset, Task MERGE, Dynamic Table y WORM."""

from __future__ import annotations

import json
import shutil
import sqlite3
from contextlib import closing
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from snowflake_elt.cdc_engine import (
    GOLD_PARQUET_SCHEMA,
    read_active_parquet_manifest,
    read_active_parquet_snapshot,
    write_parquet_atomic,
)
from snowflake_elt.config import SnowflakeConnectionSettings, SnowflakeEltConfig
from snowflake_elt.pipeline import main, run_snowflake_elt
from snowflake_elt.validator import validate_snowflake_assets

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _make_cfg(
    tmp_path: Path,
    *,
    stage_dir: Path | None = None,
    execution_mode: str = "local",
) -> SnowflakeEltConfig:
    st_dir = stage_dir or (tmp_path / "stage")
    return SnowflakeEltConfig(
        execution_mode=execution_mode,
        environment="dev",
        target_lag="5 minutes",
        stage_dir=st_dir,
        warehouse_db_path=tmp_path / "warehouse" / "snowflake_elt.db",
        parquet_dir=tmp_path / "parquet",
        exports_dir=tmp_path / "exports",
        sql_blueprint_path=PROJECT_ROOT / "sql" / "01_snowflake_elt_objects.sql",
        project_root=PROJECT_ROOT,
        snowflake=SnowflakeConnectionSettings(
            account="",
            user="",
            role="ROLE_ELT_TRANSFORM",
            warehouse="WH_ELT_TRANSFORM",
            database="RETAIL_ELT_DB",
            schema="ANALYTICS",
            auth_configured=False,
        ),
    )


def _copy_sample_stage(tmp_path: Path) -> Path:
    dst = tmp_path / "stage"
    shutil.copytree(PROJECT_ROOT / "data" / "stage", dst)
    return dst


def test_copy_into_manifest_idempotency_and_reloads_when_hash_changes(tmp_path: Path) -> None:
    stage_dir = _copy_sample_stage(tmp_path)
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)

    # 1ra corrida: carga 2 archivos (8 filas válidas, 2 en cuarentena por ON_ERROR='CONTINUE')
    r1 = run_snowflake_elt(cfg, run_id="sf-run-1", export_csv=True)
    assert r1.copy_into.files_discovered == 2
    assert r1.copy_into.files_loaded == 2
    assert r1.copy_into.files_skipped_manifest == 0
    assert r1.copy_into.rows_loaded_raw == 8
    assert r1.copy_into.rows_quarantined == 2
    assert r1.cdc_transform.stream_has_data is True
    assert r1.cdc_transform.cdc_rows_consumed == 8
    # SF-2026-0002 se actualiza por MERGE (7 órdenes únicas en Silver)
    assert r1.cdc_transform.silver_rows_total == 7
    assert r1.cdc_transform.reconciliation_delta == 0.0
    assert r1.csv_export_path is not None and Path(r1.csv_export_path).exists()

    # 2da corrida SIN cambios: manifest omite ambos archivos y Stream CDC reporta stream_has_data=False (0 reprocesadas)
    r2 = run_snowflake_elt(cfg, run_id="sf-run-2")
    assert r2.copy_into.files_loaded == 0
    assert r2.copy_into.files_skipped_manifest == 2
    assert r2.cdc_transform.stream_has_data is False
    assert r2.cdc_transform.cdc_rows_consumed == 0
    assert r2.cdc_transform.new_stream_offset == r1.cdc_transform.new_stream_offset

    # 3ra corrida: modificar contenido de orders_20260302.csv (nuevo SHA-256) -> COPY INTO SÍ recarga ese archivo
    f2 = stage_dir / "orders_20260302.csv"
    with f2.open("a", encoding="utf-8") as fh:
        fh.write("SF-2026-0008,2026-03-02,2026-03-02T18:00:00.000000Z,APAC,USD,COMPLETED,2,100.00,0.00,new@retail.example\n")

    r3 = run_snowflake_elt(cfg, run_id="sf-run-3")
    assert r3.copy_into.files_loaded == 1
    assert r3.copy_into.files_skipped_manifest == 1
    assert r3.copy_into.loaded_files == ["orders_20260302.csv"]
    assert r3.cdc_transform.stream_has_data is True
    assert r3.cdc_transform.silver_rows_total == 8
    assert r3.cdc_transform.reconciliation_delta == 0.0


def test_task_merge_updates_order_and_dynamic_table_reconciles(tmp_path: Path) -> None:
    stage_dir = _copy_sample_stage(tmp_path)
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    res = run_snowflake_elt(cfg, run_id="sf-merge-1")

    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        row = conn.execute(
            "SELECT status, net_amount, customer_email_hash FROM silver_orders WHERE order_id = 'SF-2026-0002'"
        ).fetchone()
    # SF-2026-0002 pasó de PENDING (250.00) a COMPLETED (250.00 - 25.00 = 225.00) y email hasheado (64 hex)
    assert row is not None
    assert row[0] == "COMPLETED"
    assert float(row[1]) == 225.0
    assert len(row[2]) == 64 and "@" not in row[2]

    # Verificar Parquet Silver y Gold escritos con readback
    silver_pq = pq.read_table(res.cdc_transform.silver_parquet_path)
    gold_pq = pq.read_table(res.cdc_transform.gold_parquet_path)
    assert silver_pq.num_rows == 7
    assert gold_pq.num_rows == res.cdc_transform.gold_rows_total


def test_stream_cdc_incremental_new_file_only_consumes_delta(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage"
    stage_dir.mkdir(parents=True)
    (stage_dir / "batch_a.csv").write_text(
        "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
        "ORD-1,2026-03-01,2026-03-01T10:00:00Z,LATAM,USD,COMPLETED,1,100.00,0.00,a@example.com\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    r1 = run_snowflake_elt(cfg, run_id="inc-1")
    assert r1.cdc_transform.cdc_rows_consumed == 1
    assert r1.cdc_transform.new_stream_offset == 1

    # Añadir segundo archivo en JSONL
    (stage_dir / "batch_b.jsonl").write_text(
        json.dumps(
            {
                "order_id": "ORD-2",
                "order_date": "2026-03-02",
                "updated_at_utc": "2026-03-02T11:00:00Z",
                "region": "NA",
                "currency": "USD",
                "status": "COMPLETED",
                "quantity": 2,
                "unit_price": "50.00",
                "discount_amount": "5.00",
                "customer_email": "b@example.com",
            }
        )
        + "\n{malformed-json-line\n",
        encoding="utf-8",
    )
    r2 = run_snowflake_elt(cfg, run_id="inc-2")
    assert r2.copy_into.files_loaded == 1
    assert r2.copy_into.files_skipped_manifest == 1
    assert r2.copy_into.rows_quarantined == 1
    assert r2.cdc_transform.previous_stream_offset == 1
    assert r2.cdc_transform.cdc_rows_consumed == 1
    assert r2.cdc_transform.new_stream_offset == 2
    assert r2.cdc_transform.silver_rows_total == 2


def test_quarantine_redacts_email_and_keeps_reason(tmp_path: Path) -> None:
    stage_dir = _copy_sample_stage(tmp_path)
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    run_snowflake_elt(cfg, run_id="sf-q-1")

    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        qrows = conn.execute("SELECT error_reason, raw_payload_redacted FROM quarantine_orders").fetchall()
    assert len(qrows) == 2
    for reason, payload in qrows:
        assert "ON_ERROR_CONTINUE" in reason
        assert "[REDACTED_EMAIL]" in payload
        assert "@retail.example" not in payload


def test_worm_audit_triggers_prevent_mutation(tmp_path: Path) -> None:
    stage_dir = _copy_sample_stage(tmp_path)
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    run_snowflake_elt(cfg, run_id="sf-worm-1")

    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("UPDATE elt_audit_runs SET files_loaded = 999 WHERE run_id = 'sf-worm-1'")
        with pytest.raises(sqlite3.IntegrityError, match="WORM"):
            conn.execute("DELETE FROM elt_audit_runs WHERE run_id = 'sf-worm-1'")


def test_atomic_parquet_requires_schema_when_empty(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="schema Arrow explícito"):
        write_parquet_atomic([], tmp_path / "empty.parquet", schema=None)
    p = write_parquet_atomic([], tmp_path / "empty_gold.parquet", schema=GOLD_PARQUET_SCHEMA)
    assert pq.read_table(p).num_rows == 0


def test_static_snowflake_validator_passes() -> None:
    rep = validate_snowflake_assets(PROJECT_ROOT)
    assert rep.passed is True
    assert rep.issues == []
    assert len(rep.checks_passed) == 4


def test_cli_validate_and_run_clean_json(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    rc_val = main(["--validate-snowflake", "--json-summary"])
    assert rc_val == 0
    val_out = json.loads(capsys.readouterr().out)
    assert val_out["passed"] is True

    stage_dir = _copy_sample_stage(tmp_path)
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    monkeypatch.setattr("snowflake_elt.pipeline.load_config", lambda: cfg)
    rc_run = main(["--json-summary"])
    assert rc_run == 0
    run_out = json.loads(capsys.readouterr().out)
    assert run_out["copy_into"]["rows_loaded_raw"] == 8
    assert run_out["cdc_transform"]["reconciliation_delta"] == 0.0


def test_empty_stage_dir_runs_cleanly(tmp_path: Path) -> None:
    empty_stage = tmp_path / "empty_stage"
    empty_stage.mkdir()
    cfg = _make_cfg(tmp_path, stage_dir=empty_stage)
    res = run_snowflake_elt(cfg, run_id="sf-empty-1")
    assert res.copy_into.files_discovered == 0
    assert res.cdc_transform.stream_has_data is False
    assert res.cdc_transform.reconciliation_delta == 0.0


def test_negative_net_amount_quarantined(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage_neg"
    stage_dir.mkdir()
    (stage_dir / "neg.csv").write_text(
        "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
        "ORD-NEG,2026-03-01,2026-03-01T10:00:00Z,LATAM,USD,COMPLETED,1,10.00,50.00,neg@example.com\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    res = run_snowflake_elt(cfg, run_id="sf-neg-1")
    assert res.copy_into.rows_loaded_raw == 0
    assert res.copy_into.rows_quarantined == 1


def test_task_merge_ignores_stale_older_timestamp(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage_stale"
    stage_dir.mkdir()
    (stage_dir / "01_new.csv").write_text(
        "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
        "ORD-STALE,2026-03-02,2026-03-02T12:00:00.000000Z,LATAM,USD,COMPLETED,1,500.00,0.00,s@example.com\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    run_snowflake_elt(cfg, run_id="stale-1")

    (stage_dir / "02_old.csv").write_text(
        "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
        "ORD-STALE,2026-03-01,2026-03-01T08:00:00.000000Z,LATAM,USD,PENDING,1,10.00,0.00,s@example.com\n",
        encoding="utf-8",
    )
    run_snowflake_elt(cfg, run_id="stale-2")

    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        status, net = conn.execute("SELECT status, net_amount FROM silver_orders WHERE order_id = 'ORD-STALE'").fetchone()
    assert status == "COMPLETED"
    assert float(net) == 500.0


def test_jsonl_non_object_lines_are_quarantined_without_crash(tmp_path: Path) -> None:
    stage_dir = tmp_path / "stage_non_obj"
    stage_dir.mkdir()
    valid_order_1 = json.dumps(
        {
            "order_id": "ORD-JSON-1",
            "order_date": "2026-03-01",
            "updated_at_utc": "2026-03-01T10:00:00Z",
            "region": "LATAM",
            "currency": "USD",
            "status": "COMPLETED",
            "quantity": 2,
            "unit_price": "100.00",
            "discount_amount": "10.00",
            "customer_email": "alice@example.com",
        }
    )
    valid_order_2 = json.dumps(
        {
            "order_id": "ORD-JSON-2",
            "order_date": "2026-03-02",
            "updated_at_utc": "2026-03-02T11:30:00Z",
            "region": "NA",
            "currency": "USD",
            "status": "COMPLETED",
            "quantity": 1,
            "unit_price": "75.00",
            "discount_amount": "0.00",
            "customer_email": "bob@example.com",
        }
    )
    jsonl_content = "\n".join(
        [
            "null",
            valid_order_1,
            "[1, 2, 3]",
            '"scalar"',
            "42",
            "true",
            valid_order_2,
        ]
    ) + "\n"
    (stage_dir / "mixed_non_objects.jsonl").write_text(jsonl_content, encoding="utf-8")

    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)
    res = run_snowflake_elt(cfg, run_id="sf-non-obj-1")

    assert res.copy_into.rows_parsed == 7
    assert res.copy_into.rows_loaded_raw == 2
    assert res.copy_into.rows_quarantined == 5
    assert res.cdc_transform.silver_rows_total == 2
    assert res.cdc_transform.reconciliation_delta == 0.0

    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        qrows = conn.execute(
            "SELECT file_row_number, error_reason, raw_payload_redacted "
            "FROM quarantine_orders ORDER BY file_row_number"
        ).fetchall()
    assert len(qrows) == 5
    assert [r[0] for r in qrows] == [1, 3, 4, 5, 6]
    assert all(r[1] == "JSON_NOT_OBJECT" for r in qrows)
    assert [r[2] for r in qrows] == ["null", "[1, 2, 3]", '"scalar"', "42", "true"]


def test_gold_failure_rolls_back_sqlite_and_preserves_consistent_parquet_manifest_snapshot(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fallo en etapa Gold revierte SQLite y mantiene manifest.json + Parquet en v1 sin divergencia ni huérfanos."""
    from snowflake_elt import cdc_engine

    stage_dir = tmp_path / "stage_atomic"
    stage_dir.mkdir(parents=True)
    header = "order_id,order_date,updated_at_utc,region,currency,status,quantity,unit_price,discount_amount,customer_email\n"
    (stage_dir / "batch_1.csv").write_text(
        header + "ORD-001,2026-03-01,2026-03-01T10:00:00Z,LATAM,USD,COMPLETED,1,100.00,0.00,a@example.com\n",
        encoding="utf-8",
    )
    cfg = _make_cfg(tmp_path, stage_dir=stage_dir)

    # Run 1: carga 1 fila limpia -> SQLite=1, manifest v1 -> Parquet Silver=1
    r1 = run_snowflake_elt(cfg, run_id="atomic-run-1")
    assert r1.cdc_transform.silver_rows_total == 1
    assert r1.cdc_transform.parquet_version == 1
    assert read_active_parquet_manifest(cfg.parquet_dir)["version"] == 1
    assert read_active_parquet_snapshot(cfg.parquet_dir, "silver").num_rows == 1
    assert read_active_parquet_snapshot(cfg.parquet_dir, "gold").num_rows == 1

    # Run 2: llega una 2da fila, pero simulamos fallo durante la escritura Gold después de stagear Silver v2
    (stage_dir / "batch_2.csv").write_text(
        header + "ORD-002,2026-03-02,2026-03-02T11:00:00Z,NA,USD,COMPLETED,2,75.00,0.00,b@example.com\n",
        encoding="utf-8",
    )
    real_write = cdc_engine.write_parquet_atomic

    def _fail_on_gold(rows, target_path, schema=None):
        if "dt_gold_daily_revenue" in Path(target_path).name:
            raise OSError("Simulated Gold Parquet failure")
        return real_write(rows, target_path, schema=schema)

    monkeypatch.setattr(cdc_engine, "write_parquet_atomic", _fail_on_gold)
    with pytest.raises(OSError, match="Simulated Gold Parquet failure"):
        run_snowflake_elt(cfg, run_id="atomic-run-2-fail")

    # Verificar cero divergencia: SQLite rollback a 1 fila Silver Y snapshot activo Parquet via manifest.json == 1 fila
    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        sqlite_silver_ids = [r[0] for r in conn.execute("SELECT order_id FROM silver_orders ORDER BY order_id").fetchall()]
        stream_off = conn.execute(
            "SELECT last_consumed_seq FROM stream_offsets WHERE stream_name = 'STR_RAW_ORDERS_CDC'"
        ).fetchone()[0]
    assert sqlite_silver_ids == ["ORD-001"]
    assert stream_off == 1

    active_manifest = read_active_parquet_manifest(cfg.parquet_dir)
    assert active_manifest["version"] == 1
    active_silver_tbl = read_active_parquet_snapshot(cfg.parquet_dir, "silver")
    assert active_silver_tbl.num_rows == 1
    assert active_silver_tbl.column("order_id").to_pylist() == ["ORD-001"]
    assert read_active_parquet_snapshot(cfg.parquet_dir, "gold").num_rows == 1

    # Verificar limpieza de archivos Parquet staged huérfanos de la versión fallida (v2)
    assert not (cfg.parquet_dir / "silver" / "silver_orders_v2.parquet").exists()
    assert not (cfg.parquet_dir / "gold" / "dt_gold_daily_revenue_v2.parquet").exists()

    # Run 3: recuperación limpia -> SQLite y Parquet activo avanzan ambos a 2 filas (v2)
    monkeypatch.setattr(cdc_engine, "write_parquet_atomic", real_write)
    r3 = run_snowflake_elt(cfg, run_id="atomic-run-3-recover")
    assert r3.cdc_transform.silver_rows_total == 2
    assert r3.cdc_transform.parquet_version == 2
    assert r3.cdc_transform.reconciliation_delta == 0.0
    assert read_active_parquet_manifest(cfg.parquet_dir)["version"] == 2
    assert read_active_parquet_snapshot(cfg.parquet_dir, "silver").num_rows == 2
    assert read_active_parquet_snapshot(cfg.parquet_dir, "gold").num_rows == 2
    with closing(sqlite3.connect(str(cfg.warehouse_db_path))) as conn:
        recovered_ids = [r[0] for r in conn.execute("SELECT order_id FROM silver_orders ORDER BY order_id").fetchall()]
    assert recovered_ids == ["ORD-001", "ORD-002"]


