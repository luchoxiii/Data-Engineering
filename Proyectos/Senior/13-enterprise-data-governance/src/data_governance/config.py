"""Configuración tipada de la plataforma de gobierno y calidad de datos."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]
VALID_MODES = frozenset({"local", "cloud"})


@dataclass(frozen=True)
class GovernanceConfig:
    governance_mode: str
    catalog_dir: Path
    expectations_dir: Path
    policies_dir: Path
    datasets_dir: Path
    governance_db_path: Path
    reports_dir: Path
    project_root: Path
    unity_catalog_name: str = "enterprise_prod_catalog"
    purview_account_name: str = "purview-enterprise-prod"
    dataplex_lake_id: str = "enterprise-governance-lake"
    gcp_project_id: str = "enterprise-governance-prod"
    min_dq_score_pct: float = 90.0
    max_input_file_mb: int = 100
    default_actor_role: str = "data_steward"

    def __post_init__(self) -> None:
        if self.governance_mode not in VALID_MODES:
            raise ValueError(f"GOVERNANCE_MODE inválido: '{self.governance_mode}'")
        if not (0.0 <= self.min_dq_score_pct <= 100.0):
            raise ValueError(f"MIN_DQ_SCORE_PCT fuera de [0, 100]: {self.min_dq_score_pct}")
        if not (1 <= self.max_input_file_mb <= 4096):
            raise ValueError(f"MAX_INPUT_FILE_MB fuera de [1, 4096]: {self.max_input_file_mb}")


def _resolve(env_name: str, rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> GovernanceConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)
    return GovernanceConfig(
        governance_mode=os.getenv("GOVERNANCE_MODE", "local").strip().lower(),
        catalog_dir=_resolve("CATALOG_DIR", "catalog", root),
        expectations_dir=_resolve("EXPECTATIONS_DIR", "expectations", root),
        policies_dir=_resolve("POLICIES_DIR", "policies", root),
        datasets_dir=_resolve("DATASETS_DIR", "data/datasets", root),
        governance_db_path=_resolve("GOVERNANCE_DB_PATH", "data/warehouse/governance_catalog.db", root),
        reports_dir=_resolve("REPORTS_DIR", "data/reports", root),
        project_root=root,
        unity_catalog_name=os.getenv("UNITY_CATALOG_NAME", "enterprise_prod_catalog").strip(),
        purview_account_name=os.getenv("PURVIEW_ACCOUNT_NAME", "purview-enterprise-prod").strip(),
        dataplex_lake_id=os.getenv("DATAPLEX_LAKE_ID", "enterprise-governance-lake").strip(),
        gcp_project_id=os.getenv("GCP_PROJECT_ID", "enterprise-governance-prod").strip(),
        min_dq_score_pct=float(os.getenv("MIN_DQ_SCORE_PCT", "90.0")),
        max_input_file_mb=int(os.getenv("MAX_INPUT_FILE_MB", "100")),
        default_actor_role=os.getenv("DEFAULT_ACTOR_ROLE", "data_steward").strip().lower(),
    )
