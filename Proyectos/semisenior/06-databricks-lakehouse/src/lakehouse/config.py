"""Configuración centralizada endurecida (OWASP A02/A03/A04) para el Lakehouse."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

def _detect_project_root() -> Path:
    candidate = Path(__file__).resolve().parents[2]
    if (candidate / "pyproject.toml").exists():
        return candidate
    cwd = Path.cwd().resolve()
    if (cwd / "pyproject.toml").exists():
        return cwd
    return candidate


PROJECT_ROOT = _detect_project_root()
UC_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")


@dataclass(frozen=True)
class UnityCatalogConfig:
    catalog: str = "retail_lakehouse_dev"
    bronze_schema: str = "bronze"
    silver_schema: str = "silver"
    gold_schema: str = "gold"

    def __post_init__(self) -> None:
        for fname, val in (
            ("UC_CATALOG", self.catalog),
            ("UC_BRONZE_SCHEMA", self.bronze_schema),
            ("UC_SILVER_SCHEMA", self.silver_schema),
            ("UC_GOLD_SCHEMA", self.gold_schema),
        ):
            if not UC_IDENTIFIER_RE.match(val):
                raise ValueError(f"{fname} inválido para Unity Catalog: '{val}'")


@dataclass(frozen=True)
class LakehouseConfig:
    unity_catalog: UnityCatalogConfig
    landing_data_dir: Path
    lakehouse_root_dir: Path
    quarantine_dir: Path
    project_root: Path
    log_level: str = "INFO"
    max_input_file_mb: int = 100
    vacuum_retention_hours: int = 168

    def __post_init__(self) -> None:
        if self.max_input_file_mb <= 0:
            raise ValueError("MAX_INPUT_FILE_MB debe ser mayor a 0.")
        if self.vacuum_retention_hours < 0:
            raise ValueError("DELTA_VACUUM_RETENTION_HOURS no puede ser negativo.")


def _resolve(raw: str, base: Path) -> Path:
    p = Path(raw)
    return p if p.is_absolute() else (base / p).resolve()


def load_config(env_file: Path | None = None) -> LakehouseConfig:
    target_env = env_file or (PROJECT_ROOT / ".env")
    if target_env.exists():
        load_dotenv(target_env, override=False)

    return LakehouseConfig(
        unity_catalog=UnityCatalogConfig(
            catalog=os.getenv("UC_CATALOG", "retail_lakehouse_dev").strip().lower(),
            bronze_schema=os.getenv("UC_BRONZE_SCHEMA", "bronze").strip().lower(),
            silver_schema=os.getenv("UC_SILVER_SCHEMA", "silver").strip().lower(),
            gold_schema=os.getenv("UC_GOLD_SCHEMA", "gold").strip().lower(),
        ),
        landing_data_dir=_resolve(os.getenv("LANDING_DATA_DIR", "data/landing"), PROJECT_ROOT),
        lakehouse_root_dir=_resolve(
            os.getenv("LAKEHOUSE_ROOT_DIR", "data/delta_lakehouse"), PROJECT_ROOT
        ),
        quarantine_dir=_resolve(os.getenv("QUARANTINE_DIR", "data/quarantine"), PROJECT_ROOT),
        project_root=PROJECT_ROOT,
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
        vacuum_retention_hours=int(os.getenv("DELTA_VACUUM_RETENTION_HOURS", "168")),
    )
