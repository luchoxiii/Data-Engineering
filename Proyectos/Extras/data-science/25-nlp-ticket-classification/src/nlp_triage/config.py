"""Configuración tipada y validada (OWASP CWE-20 / CWE-400) para NLP Ticket Triage."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


def _detect_project_root() -> Path:
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "schemas").exists():
        return pkg_root
    cwd = Path.cwd().resolve()
    if (cwd / "schemas").exists():
        return cwd
    return pkg_root


PROJECT_ROOT = _detect_project_root()
CLOUD_URI_RE = re.compile(r"^(s3|gs|abfss)://[A-Za-z0-9._/@:-]{3,256}$")


@dataclass(frozen=True)
class NLPTriageConfig:
    train_tickets_count: int
    infer_tickets_count: int
    test_split_ratio: float
    confidence_threshold: float
    min_class_margin: float
    random_seed: int
    max_input_tickets: int
    max_text_chars: int
    model_dir: Path
    export_dir: Path
    quarantine_dir: Path
    audit_db_path: Path
    project_root: Path
    model_cloud_uri: str = ""

    def __post_init__(self) -> None:
        if self.model_cloud_uri and not CLOUD_URI_RE.match(self.model_cloud_uri):
            raise ValueError(f"MODEL_CLOUD_URI inválido (esperado s3://, gs:// o abfss://): '{self.model_cloud_uri}'")
        if not (50 <= self.train_tickets_count <= 200_000):
            raise ValueError(f"TRAIN_TICKETS_COUNT fuera de rango [50, 200000]: {self.train_tickets_count}")
        if not (10 <= self.infer_tickets_count <= 200_000):
            raise ValueError(f"INFER_TICKETS_COUNT fuera de rango [10, 200000]: {self.infer_tickets_count}")
        if not (0.10 <= self.test_split_ratio <= 0.40):
            raise ValueError(f"TEST_SPLIT_RATIO fuera de rango [0.10, 0.40]: {self.test_split_ratio}")
        if not (0.25 <= self.confidence_threshold <= 0.99):
            raise ValueError(f"CONFIDENCE_THRESHOLD fuera de rango [0.25, 0.99]: {self.confidence_threshold}")
        if not (0.0 <= self.min_class_margin <= 0.80):
            raise ValueError(f"MIN_CLASS_MARGIN fuera de rango [0.0, 0.80]: {self.min_class_margin}")
        if not (100 <= self.max_input_tickets <= 500_000):
            raise ValueError(f"MAX_INPUT_TICKETS fuera de rango [100, 500000]: {self.max_input_tickets}")
        if not (100 <= self.max_text_chars <= 20_000):
            raise ValueError(f"MAX_TEXT_CHARS fuera de rango [100, 20000]: {self.max_text_chars}")


def _resolve(env_name: str, rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> NLPTriageConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    return NLPTriageConfig(
        train_tickets_count=int(os.getenv("TRAIN_TICKETS_COUNT", "600")),
        infer_tickets_count=int(os.getenv("INFER_TICKETS_COUNT", "150")),
        test_split_ratio=float(os.getenv("TEST_SPLIT_RATIO", "0.20")),
        confidence_threshold=float(os.getenv("CONFIDENCE_THRESHOLD", "0.62")),
        min_class_margin=float(os.getenv("MIN_CLASS_MARGIN", "0.15")),
        random_seed=int(os.getenv("RANDOM_SEED", "42")),
        max_input_tickets=int(os.getenv("MAX_INPUT_TICKETS", "200000")),
        max_text_chars=int(os.getenv("MAX_TEXT_CHARS", "4000")),
        model_dir=_resolve("MODEL_DIR", "data/models", root),
        export_dir=_resolve("EXPORT_DIR", "data/exports", root),
        quarantine_dir=_resolve("QUARANTINE_DIR", "data/quarantine", root),
        audit_db_path=_resolve("AUDIT_DB_PATH", "data/warehouse/nlp_triage_audit.db", root),
        project_root=root,
        model_cloud_uri=os.getenv("MODEL_CLOUD_URI", "").strip(),
    )
