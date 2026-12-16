"""Configuración tipada y validada (OWASP CWE-20 / CWE-918 / CWE-943) para Hybrid GraphRAG."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

from dotenv import load_dotenv

def _detect_project_root() -> Path:
    pkg_root = Path(__file__).resolve().parents[2]
    if (pkg_root / "cypher").exists() and (pkg_root / "schemas").exists():
        return pkg_root
    cwd = Path.cwd().resolve()
    if (cwd / "cypher").exists() and (cwd / "schemas").exists():
        return cwd
    return pkg_root


PROJECT_ROOT = _detect_project_root()
VALID_GRAPHRAG_MODES = frozenset({"memory", "neo4j"})
VALID_EMBEDDING_MODES = frozenset({"local_hash", "sentence_transformers"})
VALID_LLM_MODES = frozenset({"grounded_extractive", "openai_compatible"})
NEO4J_URI_RE = re.compile(r"^(bolt|bolt\+s|bolt\+ssc|neo4j|neo4j\+s|neo4j\+ssc)://[A-Za-z0-9._:-]+$")
SAFE_DB_IDENT_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_.-]{1,62}$")


@dataclass(frozen=True)
class GraphRAGConfig:
    graphrag_mode: str
    embedding_mode: str
    llm_mode: str
    neo4j_uri: str
    neo4j_database: str
    neo4j_user: str
    neo4j_password: str
    embedding_dim: int
    embedding_model: str
    llm_endpoint_url: str
    llm_model: str
    llm_api_key: str
    top_k_chunks: int
    max_graph_hops: int
    min_similarity_threshold: float
    chunk_size_chars: int
    export_dir: Path
    quarantine_dir: Path
    audit_db_path: Path
    project_root: Path

    def __post_init__(self) -> None:
        if self.graphrag_mode not in VALID_GRAPHRAG_MODES:
            raise ValueError(f"GRAPHRAG_MODE inválido: '{self.graphrag_mode}'")
        if self.embedding_mode not in VALID_EMBEDDING_MODES:
            raise ValueError(f"EMBEDDING_MODE inválido: '{self.embedding_mode}'")
        if self.llm_mode not in VALID_LLM_MODES:
            raise ValueError(f"LLM_MODE inválido: '{self.llm_mode}'")
        if not NEO4J_URI_RE.match(self.neo4j_uri):
            raise ValueError(f"NEO4J_URI inválido (CWE-20): '{self.neo4j_uri}'")
        if not SAFE_DB_IDENT_RE.match(self.neo4j_database):
            raise ValueError(f"NEO4J_DATABASE inválido (CWE-943): '{self.neo4j_database}'")
        if self.neo4j_user and not SAFE_DB_IDENT_RE.match(self.neo4j_user):
            raise ValueError(f"NEO4J_USER inválido (CWE-20): '{self.neo4j_user}'")
        if not (32 <= self.embedding_dim <= 4096):
            raise ValueError(f"EMBEDDING_DIM fuera de rango [32, 4096]: {self.embedding_dim}")
        if not (1 <= self.top_k_chunks <= 25):
            raise ValueError(f"TOP_K_CHUNKS fuera de rango [1, 25]: {self.top_k_chunks}")
        if not (1 <= self.max_graph_hops <= 4):
            raise ValueError(f"MAX_GRAPH_HOPS fuera de rango [1, 4]: {self.max_graph_hops}")
        if not (0.0 <= self.min_similarity_threshold <= 1.0):
            raise ValueError(f"MIN_SIMILARITY_THRESHOLD fuera de rango [0, 1]: {self.min_similarity_threshold}")
        if not (80 <= self.chunk_size_chars <= 4000):
            raise ValueError(f"CHUNK_SIZE_CHARS fuera de rango [80, 4000]: {self.chunk_size_chars}")
        if self.llm_endpoint_url:
            parsed = urlparse(self.llm_endpoint_url)
            if parsed.scheme != "https" or not parsed.hostname:
                raise ValueError(
                    f"LLM_ENDPOINT_URL debe usar HTTPS válido (OWASP A10 / CWE-918): '{self.llm_endpoint_url}'"
                )


def _resolve(env_name: str, rel: str, root: Path) -> Path:
    raw = os.getenv(env_name, "").strip()
    p = Path(raw) if raw else (root / rel)
    return p if p.is_absolute() else (root / p).resolve()


def load_config(project_root: Path | None = None) -> GraphRAGConfig:
    root = (project_root or PROJECT_ROOT).resolve()
    load_dotenv(root / ".env", override=False)

    return GraphRAGConfig(
        graphrag_mode=os.getenv("GRAPHRAG_MODE", "memory").strip().lower(),
        embedding_mode=os.getenv("EMBEDDING_MODE", "local_hash").strip().lower(),
        llm_mode=os.getenv("LLM_MODE", "grounded_extractive").strip().lower(),
        neo4j_uri=os.getenv("NEO4J_URI", "bolt://127.0.0.1:7687").strip(),
        neo4j_database=os.getenv("NEO4J_DATABASE", "neo4j").strip(),
        neo4j_user=os.getenv("NEO4J_USER", "neo4j").strip(),
        neo4j_password=os.getenv("NEO4J_PASSWORD", ""),
        embedding_dim=int(os.getenv("EMBEDDING_DIM", "128")),
        embedding_model=os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2").strip(),
        llm_endpoint_url=os.getenv("LLM_ENDPOINT_URL", "").strip(),
        llm_model=os.getenv("LLM_MODEL", "gpt-4o-mini").strip(),
        llm_api_key=os.getenv("LLM_API_KEY", ""),
        top_k_chunks=int(os.getenv("TOP_K_CHUNKS", "4")),
        max_graph_hops=int(os.getenv("MAX_GRAPH_HOPS", "3")),
        min_similarity_threshold=float(os.getenv("MIN_SIMILARITY_THRESHOLD", "0.18")),
        chunk_size_chars=int(os.getenv("CHUNK_SIZE_CHARS", "320")),
        export_dir=_resolve("EXPORT_DIR", "data/exports", root),
        quarantine_dir=_resolve("QUARANTINE_DIR", "data/quarantine", root),
        audit_db_path=_resolve("AUDIT_DB_PATH", "data/warehouse/graphrag_audit.db", root),
        project_root=root,
    )
