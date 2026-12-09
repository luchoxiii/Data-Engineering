"""Pruebas de integración del pipeline completo (dry-run y PostgreSQL real)."""

from __future__ import annotations

from pathlib import Path

import psycopg
import pytest

from retail_etl.config import PipelineConfig, load_config
from retail_etl.pipeline import run_pipeline


def test_pipeline_dry_run_end_to_end(tmp_path: Path, project_raw_dir: Path) -> None:
    """Verifica extracción + transformación + cuarentena de punta a punta sin BD."""
    base_cfg = load_config()
    cfg = PipelineConfig(
        db=base_cfg.db,
        raw_data_dir=project_raw_dir,
        quarantine_dir=tmp_path / "quarantine",
        schema_sql_path=base_cfg.schema_sql_path,
    )

    metrics = run_pipeline(cfg, dry_run=True)

    assert metrics.status == "SUCCESS"
    assert metrics.files_processed == 2
    assert metrics.rows_read == 26
    assert metrics.rows_quarantined == 7
    assert metrics.rows_duplicates == 2
    assert metrics.rows_valid == 17
    assert metrics.rows_loaded == 0

    quarantine_files = list(cfg.quarantine_dir.glob("quarantine_*.csv"))
    assert len(quarantine_files) == 1


def _postgres_is_available(cfg: PipelineConfig) -> bool:
    try:
        with psycopg.connect(cfg.db.dsn, connect_timeout=2):
            return True
    except Exception:
        return False


@pytest.mark.integration
def test_pipeline_idempotent_load_into_postgres(
    tmp_path: Path, project_raw_dir: Path
) -> None:
    """Ejecuta el pipeline dos veces contra PostgreSQL y valida ausencia de duplicados."""
    base_cfg = load_config()
    if not _postgres_is_available(base_cfg):
        pytest.skip(
            "PostgreSQL no está disponible localmente; levantar con "
            "`docker compose up -d` o `podman compose up -d`."
        )

    cfg = PipelineConfig(
        db=base_cfg.db,
        raw_data_dir=project_raw_dir,
        quarantine_dir=tmp_path / "quarantine",
        schema_sql_path=base_cfg.schema_sql_path,
    )

    first_run = run_pipeline(cfg, dry_run=False)
    second_run = run_pipeline(cfg, dry_run=False)

    assert first_run.status == "SUCCESS"
    assert second_run.status == "SUCCESS"
    assert first_run.rows_loaded == 17
    assert second_run.rows_loaded == 17

    with psycopg.connect(cfg.db.dsn) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM retail.sales;")
            total_sales = cur.fetchone()[0]
            cur.execute(
                "SELECT COUNT(*) FROM retail.etl_runs WHERE run_id IN (%s, %s) AND status = 'SUCCESS';",
                (first_run.run_id, second_run.run_id),
            )
            recorded_runs = cur.fetchone()[0]

    assert total_sales == 17
    assert recorded_runs == 2
