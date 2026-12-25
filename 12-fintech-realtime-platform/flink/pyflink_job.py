"""Job productivo PyFlink (Table API + Checkpointing RocksDB EXACTLY_ONCE) para cluster Flink."""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Any

SAFE_BOOTSTRAP_RE = re.compile(r"^[A-Za-z0-9._:-]+(,[A-Za-z0-9._:-]+)*$")


def split_sql_statements(raw_sql: str) -> list[str]:
    """Divide sentencias Flink SQL ignorando comentarios de línea `--` (evita cortes por `;` en comentarios)."""
    cleaned_lines = [ln for ln in raw_sql.splitlines() if not ln.lstrip().startswith("--")]
    cleaned = "\n".join(cleaned_lines)
    return [stmt.strip() for stmt in cleaned.split(";") if stmt.strip()]


def build_and_submit_pyflink_job(
    sql_script_path: Path | None = None,
    *,
    wait_for_job: bool | None = None,
) -> Any:
    """Ejecuta el job Flink SQL con RocksDB EXACTLY_ONCE y credenciales externalizadas."""
    try:
        from pyflink.datastream import CheckpointingMode, StreamExecutionEnvironment
        from pyflink.table import StreamTableEnvironment
    except ImportError as exc:
        raise RuntimeError(
            "PyFlink requiere instalar `pip install -e .[flink]` o enviar el job al cluster Flink "
            "(ver compose.yaml y docs/GUARANTEES_AND_REPROCESSING.md)."
        ) from exc

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092").strip()
    if not bootstrap or not SAFE_BOOTSTRAP_RE.match(bootstrap):
        raise ValueError(f"KAFKA_BOOTSTRAP_SERVERS inválido (CWE-20): '{bootstrap}'")

    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(30_000, CheckpointingMode.EXACTLY_ONCE)
    env.get_checkpoint_config().set_min_pause_between_checkpoints(10_000)
    env.get_checkpoint_config().set_checkpoint_timeout(60_000)

    t_env = StreamTableEnvironment.create(env)
    t_env.get_config().set("state.backend.type", "rocksdb")
    t_env.get_config().set("table.exec.state.ttl", "24 h")

    script = sql_script_path or (Path(__file__).resolve().parent / "fraud_detection_job.sql")
    raw_sql = script.read_text(encoding="utf-8").replace("${KAFKA_BOOTSTRAP_SERVERS}", bootstrap)
    last_result: Any = None
    for stmt in split_sql_statements(raw_sql):
        last_result = t_env.execute_sql(stmt)

    should_wait = (
        wait_for_job
        if wait_for_job is not None
        else os.getenv("PYFLINK_WAIT_JOB", "0").strip() in {"1", "true", "yes"}
    )
    if should_wait and last_result is not None and hasattr(last_result, "wait"):
        last_result.wait()
    return last_result


if __name__ == "__main__":
    build_and_submit_pyflink_job()
