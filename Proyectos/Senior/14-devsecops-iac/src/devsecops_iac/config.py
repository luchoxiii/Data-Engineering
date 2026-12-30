"""Configuración centralizada validada (CWE-20 / OWASP A05) para 14-devsecops-iac."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

VALID_ENVIRONMENTS: frozenset[str] = frozenset({"dev", "staging", "prod"})
VALID_EXECUTION_MODES: frozenset[str] = frozenset({"local", "cloud"})
SAFE_CLOUD_NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")
SAFE_TICKET_RE = re.compile(r"^(?:|CHG-[0-9]{4,10}|APR-[A-Za-z0-9_-]{4,32})$")


def _detect_project_root() -> Path:
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "terraform").exists() and (pkg_root / "k8s").exists():
        return pkg_root
    cwd = Path.cwd().resolve()
    if (cwd / "terraform").exists() and (cwd / "k8s").exists():
        return cwd
    return pkg_root


PROJECT_ROOT = _detect_project_root()


@dataclass(frozen=True)
class DevSecOpsConfig:
    target_env: str
    execution_mode: str
    tf_state_bucket: str
    tf_state_lock_table: str
    cloud_region: str
    prod_approval_ticket: str
    reports_dir: Path
    audit_db_path: Path
    project_root: Path
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        if self.target_env not in VALID_ENVIRONMENTS:
            raise ValueError(f"TARGET_ENV inválido: '{self.target_env}'. Use dev, staging o prod.")
        if self.execution_mode not in VALID_EXECUTION_MODES:
            raise ValueError(f"EXECUTION_MODE inválido: '{self.execution_mode}'. Use local o cloud.")
        if not SAFE_CLOUD_NAME_RE.match(self.tf_state_bucket):
            raise ValueError(f"TF_STATE_BUCKET inválido (CWE-20): '{self.tf_state_bucket}'")
        if not SAFE_CLOUD_NAME_RE.match(self.tf_state_lock_table):
            raise ValueError(f"TF_STATE_LOCK_TABLE inválido (CWE-20): '{self.tf_state_lock_table}'")
        if not SAFE_TICKET_RE.match(self.prod_approval_ticket):
            raise ValueError(
                f"PROD_APPROVAL_TICKET inválido (esperado CHG-xxxx o APR-xxxx): '{self.prod_approval_ticket}'"
            )


def _resolve(env_var: str, default_rel: str, root: Path) -> Path:
    raw = os.getenv(env_var, "").strip()
    p = Path(raw) if raw else (root / default_rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> DevSecOpsConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)
    return DevSecOpsConfig(
        target_env=os.getenv("TARGET_ENV", "dev").strip().lower(),
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        tf_state_bucket=os.getenv("TF_STATE_BUCKET", "enterprise-tfstate-devsecops-14").strip().lower(),
        tf_state_lock_table=os.getenv("TF_STATE_LOCK_TABLE", "enterprise-tflock-devsecops-14").strip().lower(),
        cloud_region=os.getenv("CLOUD_REGION", "us-east-1").strip().lower(),
        prod_approval_ticket=os.getenv("PROD_APPROVAL_TICKET", "").strip(),
        reports_dir=_resolve("REPORTS_DIR", "data/reports", root),
        audit_db_path=_resolve("AUDIT_DB_PATH", "data/warehouse/devsecops_audit.db", root),
        project_root=root,
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
    )
