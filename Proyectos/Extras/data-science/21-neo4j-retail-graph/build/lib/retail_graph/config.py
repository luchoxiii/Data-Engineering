"""Configuración tipada y validada (OWASP CWE-20 / CWE-943) para Neo4j Retail Graph."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

def _detect_project_root() -> Path:
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "cypher").exists():
        return pkg_root
    cwd = Path.cwd().resolve()
    if (cwd / "cypher").exists():
        return cwd
    return pkg_root


PROJECT_ROOT = _detect_project_root()
VALID_GRAPH_MODES = frozenset({"memory", "neo4j"})
NEO4J_URI_RE = re.compile(r"^(bolt|bolt\+s|bolt\+ssc|neo4j|neo4j\+s|neo4j\+ssc)://[A-Za-z0-9._:-]+$")
SAFE_DB_IDENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{1,62}$")


@dataclass(frozen=True)
class RetailGraphConfig:
    graph_mode: str
    neo4j_uri: str
    neo4j_database: str
    neo4j_user: str
    neo4j_password: str
    default_orders_count: int
    min_jaccard_similarity: float
    top_k_recommendations: int
    min_copurchase_support: int
    louvain_resolution: float
    pagerank_damping: float
    export_dir: Path
    quarantine_dir: Path
    audit_db_path: Path
    max_input_rows: int
    project_root: Path

    def __post_init__(self) -> None:
        if self.graph_mode not in VALID_GRAPH_MODES:
            raise ValueError(f"GRAPH_MODE inválido: '{self.graph_mode}'")
        if not NEO4J_URI_RE.match(self.neo4j_uri):
            raise ValueError(f"NEO4J_URI inválido (CWE-20): '{self.neo4j_uri}'")
        if not SAFE_DB_IDENT_RE.match(self.neo4j_database):
            raise ValueError(f"NEO4J_DATABASE inválido (CWE-943): '{self.neo4j_database}'")
        if self.neo4j_user and not SAFE_DB_IDENT_RE.match(self.neo4j_user):
            raise ValueError(f"NEO4J_USER inválido (CWE-20): '{self.neo4j_user}'")
        if not (20 <= self.default_orders_count <= 250_000):
            raise ValueError(f"DEFAULT_ORDERS_COUNT fuera de rango [20, 250000]: {self.default_orders_count}")
        if not (0.0 < self.min_jaccard_similarity <= 1.0):
            raise ValueError(f"MIN_JACCARD_SIMILARITY fuera de rango (0, 1]: {self.min_jaccard_similarity}")
        if not (1 <= self.top_k_recommendations <= 50):
            raise ValueError(f"TOP_K_RECOMMENDATIONS fuera de rango [1, 50]: {self.top_k_recommendations}")
        if not (1 <= self.min_copurchase_support <= 10_000):
            raise ValueError(f"MIN_COPURCHASE_SUPPORT fuera de rango [1, 10000]: {self.min_copurchase_support}")
        if not (0.1 <= self.louvain_resolution <= 10.0):
            raise ValueError(f"LOUVAIN_RESOLUTION fuera de rango [0.1, 10.0]: {self.louvain_resolution}")
        if not (0.1 <= self.pagerank_damping < 1.0):
            raise ValueError(f"PAGERANK_DAMPING fuera de rango [0.1, 1.0): {self.pagerank_damping}")
        if not (100 <= self.max_input_rows <= 1_000_000):
            raise ValueError(f"MAX_INPUT_ROWS fuera de rango [100, 1000000]: {self.max_input_rows}")


def _resolve(env_name: str, rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> RetailGraphConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    return RetailGraphConfig(
        graph_mode=os.getenv("GRAPH_MODE", "memory").strip().lower(),
        neo4j_uri=os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687").strip(),
        neo4j_database=os.getenv("NEO4J_DATABASE", "neo4j").strip(),
        neo4j_user=os.getenv("NEO4J_USER", "neo4j").strip(),
        neo4j_password=os.getenv("NEO4J_PASSWORD", ""),
        default_orders_count=int(os.getenv("DEFAULT_ORDERS_COUNT", "1200")),
        min_jaccard_similarity=float(os.getenv("MIN_JACCARD_SIMILARITY", "0.15")),
        top_k_recommendations=int(os.getenv("TOP_K_RECOMMENDATIONS", "5")),
        min_copurchase_support=int(os.getenv("MIN_COPURCHASE_SUPPORT", "2")),
        louvain_resolution=float(os.getenv("LOUVAIN_RESOLUTION", "1.0")),
        pagerank_damping=float(os.getenv("PAGERANK_DAMPING", "0.85")),
        export_dir=_resolve("EXPORT_DIR", "data/exports", root),
        quarantine_dir=_resolve("QUARANTINE_DIR", "data/quarantine", root),
        audit_db_path=_resolve("AUDIT_DB_PATH", "data/warehouse/graph_audit.db", root),
        max_input_rows=int(os.getenv("MAX_INPUT_ROWS", "250000")),
        project_root=root,
    )
