"""Controles OWASP del Lakehouse: anti-Path Traversal, hash PII, CSV Formula Injection y gobernanza."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

SAFE_SEGMENT_RE = re.compile(r"^[a-z][a-z0-9_]{1,62}$")
FORMULA_PREFIXES: tuple[str, ...] = ("=", "+", "-", "@", "\t", "\r", "\n")
SAFE_NEGATIVE_NUM_RE = re.compile(r"^-\d+(?:\.\d+)?$")
TOKEN_LEAK_RE = re.compile(
    r"(dapi[a-z0-9-]{16,}|AccountKey\s*=|SharedAccessSignature\s*=|ClientSecret\s*=|"
    r"-----BEGIN\s+[A-Z ]*PRIVATE\s+KEY-----|Bearer\s+[A-Za-z0-9._-]{20,}|[?&]sig=[A-Za-z0-9%+/=]{16,})",
    re.IGNORECASE,
)


def safe_table_path(lakehouse_root: Path, layer: str, table_name: str) -> Path:
    """Resuelve la ruta física de una tabla Delta impidiendo Path Traversal (OWASP A01 / CWE-22)."""
    if not SAFE_SEGMENT_RE.match(layer):
        raise ValueError(f"Nombre de capa Medallion inválido o inseguro: '{layer}'")
    if not SAFE_SEGMENT_RE.match(table_name):
        raise ValueError(f"Nombre de tabla Delta inválido o inseguro: '{table_name}'")

    root = lakehouse_root.resolve()
    candidate = (root / layer / table_name).resolve()
    if not candidate.is_relative_to(root) or candidate == root:
        raise ValueError(f"Ruta fuera del directorio del Lakehouse: '{layer}/{table_name}'")
    return candidate


def hash_pii_email(email: str) -> str:
    """Seudonimiza correos electrónicos con SHA-256 determinístico (protección PII)."""
    return hashlib.sha256(email.strip().lower().encode("utf-8")).hexdigest()


def sanitize_csv_value(value: object) -> object:
    """Mitiga CSV Formula Injection (OWASP CWE-1236) ante cualquier espacio/salto Unicode."""
    if pd.isna(value):
        return value
    text = str(value)
    stripped = text.lstrip()
    if (text and text[0] in FORMULA_PREFIXES) or (stripped and stripped[0] in FORMULA_PREFIXES):
        if text == stripped and SAFE_NEGATIVE_NUM_RE.match(stripped):
            return text
        return f"'{text}"
    return text


def read_checked_csv(csv_path: Path, max_file_size_mb: int = 100) -> pd.DataFrame:
    """Lee un CSV de entrada verificando existencia, tamaño máximo (CWE-400) y UTF-8 BOM."""
    if not csv_path.exists() or not csv_path.is_file():
        raise FileNotFoundError(f"Archivo de entrada no encontrado: {csv_path}")
    size_bytes = csv_path.stat().st_size
    if size_bytes == 0:
        raise ValueError(f"Archivo CSV vacío: {csv_path.name}")
    if size_bytes > max_file_size_mb * 1024 * 1024:
        raise ValueError(
            f"El archivo '{csv_path.name}' excede el límite permitido de {max_file_size_mb} MB."
        )
    df = pd.read_csv(csv_path, dtype=str, encoding="utf-8-sig", keep_default_na=True)
    normalized = [c.strip().lower() for c in df.columns]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas duplicadas tras normalizar en '{csv_path.name}': {dups}")
    df.columns = normalized
    return df


@dataclass(frozen=True)
class GovernanceReport:
    is_valid: bool
    checks_passed: list[str]
    errors: list[str]


def validate_governance_artifacts(project_root: Path) -> GovernanceReport:
    """Verifica que Unity Catalog SQL y Databricks Asset Bundle cumplan RBAC y OWASP."""
    errors: list[str] = []
    passed: list[str] = []

    uc_sql_path = project_root / "sql" / "01_unity_catalog_governance.sql"
    dab_path = project_root / "databricks.yml"

    if not uc_sql_path.exists():
        errors.append("Falta sql/01_unity_catalog_governance.sql")
    else:
        uc_sql = uc_sql_path.read_text(encoding="utf-8")
        if "CREATE CATALOG" in uc_sql and "CREATE SCHEMA" in uc_sql:
            passed.append("unity_catalog_hierarchy")
        else:
            errors.append("Unity Catalog SQL debe definir catálogo y esquemas Medallion.")

        if "GRANT USE SCHEMA, SELECT ON SCHEMA" in uc_sql and "bi_service_principal" in uc_sql:
            passed.append("rbac_least_privilege")
        else:
            errors.append("Unity Catalog SQL debe incluir grants RBAC de privilegios mínimos.")

        if "mask_email_hash" in uc_sql:
            passed.append("pii_dynamic_masking")
        else:
            errors.append("Unity Catalog SQL debe incluir función de enmascaramiento de PII.")

        if TOKEN_LEAK_RE.search(uc_sql):
            errors.append("[OWASP A02] Secreto/token detectado en Unity Catalog SQL.")

    if not dab_path.exists():
        errors.append("Falta databricks.yml")
    else:
        dab = dab_path.read_text(encoding="utf-8")
        if "bronze_ingestion" in dab and "silver_cleaning" in dab and "gold_aggregations" in dab:
            passed.append("dab_medallion_dag")
        else:
            errors.append("databricks.yml debe orquestar tareas bronze, silver y gold.")

        if TOKEN_LEAK_RE.search(dab):
            errors.append("[OWASP A02] Secreto/token detectado en databricks.yml.")

    notebooks_dir = project_root / "notebooks"
    if notebooks_dir.exists():
        for nb in sorted(notebooks_dir.glob("*.py")):
            if TOKEN_LEAK_RE.search(nb.read_text(encoding="utf-8")):
                errors.append(f"[OWASP A02] Secreto/token detectado en notebook '{nb.name}'.")

    return GovernanceReport(is_valid=(len(errors) == 0), checks_passed=passed, errors=errors)
