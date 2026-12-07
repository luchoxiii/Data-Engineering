"""Controles OWASP para 08-spark-processing: anti-Path Traversal, CWE-1236 y límites anti-DoS."""

from __future__ import annotations

import re
from pathlib import Path

try:
    from portfolio_fast_core import sanitize_csv_value_rs as _sanitize_csv_value_rs
except ImportError:  # pragma: no cover - fallback a Python puro
    _sanitize_csv_value_rs = None

FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
SAFE_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,64}$")
SAFE_SEGMENT_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
SAFE_HIVE_SEGMENT_RE = re.compile(r"^[a-z0-9_]{1,32}=[a-z0-9_-]{1,64}$")


def sanitize_csv_value(value: object) -> object:
    """Neutraliza CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
    if not isinstance(value, str) or not value:
        return value
    if _sanitize_csv_value_rs is not None:
        return _sanitize_csv_value_rs(value)
    stripped = value.lstrip()
    if (value and value[0] in FORMULA_PREFIXES) or (stripped and stripped[0] in FORMULA_PREFIXES):
        if value == stripped and SAFE_NEGATIVE_NUM_RE.match(stripped):
            return value
        return "'" + value
    return value


def validate_run_id(run_id: str) -> str:
    """Valida run_id antes de construir nombres de archivo en cuarentena (CWE-22)."""
    if not SAFE_RUN_ID_RE.match(run_id):
        raise ValueError(f"run_id inválido (posible Path Traversal): '{run_id}'")
    return run_id


def safe_subpath(root: Path, *parts: str, allow_hive: bool = False) -> Path:
    """Construye una subruta garantizando contención dentro de root (OWASP A01 / CWE-22)."""
    base = root.resolve()
    for part in parts:
        is_ok = SAFE_SEGMENT_RE.match(part) or (allow_hive and SAFE_HIVE_SEGMENT_RE.match(part))
        if not is_ok:
            raise ValueError(f"Segmento de ruta inseguro: '{part}'")
    candidate = base.joinpath(*parts).resolve()
    if not candidate.is_relative_to(base):
        raise ValueError(f"Path Traversal detectado fuera de '{base}': '{candidate}'")
    return candidate


def check_file_size(file_path: Path, max_mb: int) -> int:
    """Valida existencia, archivo regular y límite de tamaño (OWASP A04 / CWE-400)."""
    if not file_path.exists() or not file_path.is_file():
        raise FileNotFoundError(f"Archivo de entrada no encontrado: {file_path}")
    size_bytes = file_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Archivo de entrada vacío: {file_path.name}")
    if size_bytes > max_mb * 1024 * 1024:
        raise ValueError(
            f"Archivo '{file_path.name}' excede el límite MAX_INPUT_FILE_MB ({max_mb} MB)."
        )
    return size_bytes
