"""Configuración validada (CWE-20 / OWASP A05) para 15-enterprise-data-platform."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

VALID_ENVS: frozenset[str] = frozenset({"dev", "staging", "prod"})
VALID_MODES: frozenset[str] = frozenset({"local", "cloud"})
VALID_ROLES: frozenset[str] = frozenset({"analyst", "engineer", "admin"})
SAFE_BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9-]{2,62}$")


def _detect_project_root() -> Path:
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "terraform").exists() and (pkg_root / "dbt").exists():
        return pkg_root
    cwd = Path.cwd().resolve()
    if (cwd / "terraform").exists() and (cwd / "dbt").exists():
        return cwd
    return pkg_root


PROJECT_ROOT = _detect_project_root()


@dataclass(frozen=True)
class PlatformConfig:
    platform_env: str
    execution_mode: str
    default_serving_role: str
    lakehouse_dir: Path
    serving_db_path: Path
    reports_dir: Path
    cloud_bucket: str
    cloud_region: str
    slo_max_error_rate: float
    slo_max_freshness_seconds: int
    project_root: Path
    log_level: str = "INFO"
    slo_max_p95_latency_ms: float = 50.0
    min_expected_records: int = 1

    def __post_init__(self) -> None:
        if self.platform_env not in VALID_ENVS:
            raise ValueError(f"PLATFORM_ENV inválido: '{self.platform_env}'. Use dev, staging o prod.")
        if self.execution_mode not in VALID_MODES:
            raise ValueError(f"EXECUTION_MODE inválido: '{self.execution_mode}'. Use local o cloud.")
        if self.default_serving_role not in VALID_ROLES:
            raise ValueError(f"DEFAULT_SERVING_ROLE inválido: '{self.default_serving_role}'. Use analyst, engineer o admin.")
        if not SAFE_BUCKET_RE.match(self.cloud_bucket):
            raise ValueError(f"CLOUD_BUCKET inválido (CWE-20): '{self.cloud_bucket}'")
        if not (0.0 < self.slo_max_error_rate <= 1.0):
            raise ValueError("SLO_MAX_ERROR_RATE debe estar en (0.0, 1.0].")
        if self.slo_max_freshness_seconds <= 0:
            raise ValueError("SLO_MAX_FRESHNESS_SECONDS debe ser > 0.")
        if self.slo_max_p95_latency_ms <= 0.0:
            raise ValueError("SLO_MAX_P95_LATENCY_MS debe ser > 0.")
        if self.min_expected_records < 1:
            raise ValueError("SLO_MIN_EXPECTED_RECORDS debe ser >= 1.")


def _resolve(env_var: str, default_rel: str, root: Path) -> Path:
    raw = os.getenv(env_var, "").strip()
    p = Path(raw) if raw else (root / default_rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> PlatformConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)
    return PlatformConfig(
        platform_env=os.getenv("PLATFORM_ENV", "dev").strip().lower(),
        execution_mode=os.getenv("EXECUTION_MODE", "local").strip().lower(),
        default_serving_role=os.getenv("DEFAULT_SERVING_ROLE", "analyst").strip().lower(),
        lakehouse_dir=_resolve("LAKEHOUSE_DIR", "data/lakehouse", root),
        serving_db_path=_resolve("SERVING_DB_PATH", "data/warehouse/enterprise_platform.db", root),
        reports_dir=_resolve("REPORTS_DIR", "data/reports", root),
        cloud_bucket=os.getenv("CLOUD_BUCKET", "enterprise-platform-lakehouse-15").strip().lower(),
        cloud_region=os.getenv("CLOUD_REGION", "us-east-1").strip().lower(),
        slo_max_error_rate=float(os.getenv("SLO_MAX_ERROR_RATE", "0.05")),
        slo_max_freshness_seconds=int(os.getenv("SLO_MAX_FRESHNESS_SECONDS", "300")),
        project_root=root,
        log_level=os.getenv("LOG_LEVEL", "INFO").strip().upper(),
        slo_max_p95_latency_ms=float(os.getenv("SLO_MAX_P95_LATENCY_MS", "50.0")),
        min_expected_records=int(os.getenv("SLO_MIN_EXPECTED_RECORDS", "1")),
    )
