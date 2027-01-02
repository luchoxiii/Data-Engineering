"""Configuración validada (CWE-20) para Proyecto 23 - Modern Cloud ELT on Snowflake."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

VALID_MODES = frozenset({"local", "snowflake"})
VALID_ENVS = frozenset({"dev", "staging", "prod"})
SAFE_TARGET_LAG_RE = re.compile(r"^[1-9][0-9]{0,2}\s+(?:second|seconds|minute|minutes|hour|hours)$")
SAFE_SF_IDENT_RE = re.compile(r"^[A-Za-z0-9_.-]{1,128}$")


@dataclass(frozen=True)
class SnowflakeConnectionSettings:
    account: str
    user: str
    role: str
    warehouse: str
    database: str
    schema: str
    auth_configured: bool


@dataclass(frozen=True)
class SnowflakeEltConfig:
    execution_mode: str
    environment: str
    target_lag: str
    stage_dir: Path
    warehouse_db_path: Path
    parquet_dir: Path
    exports_dir: Path
    sql_blueprint_path: Path
    project_root: Path
    snowflake: SnowflakeConnectionSettings

    def __post_init__(self) -> None:
        if self.execution_mode not in VALID_MODES:
            raise ValueError(f"EXECUTION_MODE inválido: {self.execution_mode!r}")
        if self.environment not in VALID_ENVS:
            raise ValueError(f"ELT_ENV inválido: {self.environment!r}")
        if not SAFE_TARGET_LAG_RE.match(self.target_lag):
            raise ValueError(f"DYNAMIC_TABLE_TARGET_LAG inválido: {self.target_lag!r}")


def _is_real_env_value(val: str) -> bool:
    cleaned = val.strip()
    if not cleaned:
        return False
    low = cleaned.lower()
    return not (low.startswith("replace_") or low.startswith("change_me"))


def validate_snowflake_cloud_requirements(cfg: SnowflakeEltConfig) -> list[str]:
    """Verifica estrictamente las variables y dependencias para EXECUTION_MODE=snowflake (fail-closed)."""
    missing: list[str] = []
    sf = cfg.snowflake
    for field_name, val in (
        ("SNOWFLAKE_ACCOUNT", sf.account),
        ("SNOWFLAKE_USER", sf.user),
        ("SNOWFLAKE_ROLE", sf.role),
        ("SNOWFLAKE_WAREHOUSE", sf.warehouse),
        ("SNOWFLAKE_DATABASE", sf.database),
        ("SNOWFLAKE_SCHEMA", sf.schema),
    ):
        if not _is_real_env_value(val) or not SAFE_SF_IDENT_RE.match(val):
            missing.append(field_name)
    if not sf.auth_configured:
        missing.append("SNOWFLAKE_PASSWORD (or SNOWFLAKE_PRIVATE_KEY_PATH)")
    return missing


def load_config(project_root: Path | None = None) -> SnowflakeEltConfig:
    root = (project_root or Path(__file__).resolve().parents[2]).resolve()
    load_dotenv(root / ".env", override=False)

    sf_pass = os.getenv("SNOWFLAKE_PASSWORD", "")
    sf_key = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH", "")
    auth_ok = _is_real_env_value(sf_pass) or _is_real_env_value(sf_key)

    sf_settings = SnowflakeConnectionSettings(
        account=os.getenv("SNOWFLAKE_ACCOUNT", "").strip(),
        user=os.getenv("SNOWFLAKE_USER", "").strip(),
        role=os.getenv("SNOWFLAKE_ROLE", "ROLE_ELT_TRANSFORM").strip(),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "WH_ELT_TRANSFORM").strip(),
        database=os.getenv("SNOWFLAKE_DATABASE", "RETAIL_ELT_DB").strip(),
        schema=os.getenv("SNOWFLAKE_SCHEMA", "ANALYTICS").strip(),
        auth_configured=auth_ok,
    )

    data_root = root / "data"
    return SnowflakeEltConfig(
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        environment=os.getenv("ELT_ENV", "dev").strip().lower(),
        target_lag=os.getenv("DYNAMIC_TABLE_TARGET_LAG", "5 minutes").strip().lower(),
        stage_dir=data_root / "stage",
        warehouse_db_path=data_root / "warehouse" / "snowflake_elt.db",
        parquet_dir=data_root / "parquet",
        exports_dir=data_root / "exports",
        sql_blueprint_path=root / "sql" / "01_snowflake_elt_objects.sql",
        project_root=root,
        snowflake=sf_settings,
    )
