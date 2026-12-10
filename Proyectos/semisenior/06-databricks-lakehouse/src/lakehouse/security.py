"""Controles OWASP del Lakehouse: anti-Path Traversal, hash PII, CSV Formula Injection y gobernanza."""

from __future__ import annotations

import csv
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
    with csv_path.open("r", encoding="utf-8-sig", newline="") as fh:
        raw_header = next(csv.reader(fh), None)
    if not raw_header:
        raise ValueError(f"Archivo CSV vacío sin encabezados: {csv_path.name}")
    normalized = [c.strip().lower() for c in raw_header]
    seen: set[str] = set()
    dups = sorted({c for c in normalized if c in seen or seen.add(c)})
    if dups:
        raise ValueError(f"Columnas duplicadas tras normalizar en '{csv_path.name}': {dups}")
    df = pd.read_csv(csv_path, dtype=str, encoding="utf-8-sig", keep_default_na=True)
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

        if (
            "mask_email_hash" in uc_sql
            and "SET MASK" in uc_sql
            and "mask_raw_email" in uc_sql
            and "etl_service_principals" in uc_sql
        ):
            passed.append("pii_dynamic_masking")
        else:
            errors.append(
                "Unity Catalog SQL debe definir mask_raw_email (con etl_service_principals) + mask_email_hash y aplicarlas con SET MASK."
            )

        uc_sql_code = "\n".join(
            ln for ln in uc_sql.splitlines() if not ln.lstrip().startswith("--")
        )
        if (
            "CREATE TABLE IF NOT EXISTS" in uc_sql_code
            and "CREATE VOLUME IF NOT EXISTS" in uc_sql_code
            and uc_sql_code.find("CREATE TABLE IF NOT EXISTS") < uc_sql_code.find("SET MASK")
        ):
            passed.append("unity_catalog_idempotent_ddl_and_volumes")
        else:
            errors.append(
                "Unity Catalog SQL debe crear Volume y tablas Delta (CREATE TABLE IF NOT EXISTS) antes de aplicar SET MASK."
            )

        if "SET TAGS" in uc_sql and "delta.enableChangeDataFeed" in uc_sql:
            passed.append("unity_catalog_tagging_and_cdf")
        else:
            errors.append("Unity Catalog SQL debe declarar SET TAGS de clasificación y delta.enableChangeDataFeed.")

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

        if (
            "job_clusters:" in dab
            and "data_security_mode: USER_ISOLATION" in dab
            and "dev-azure:" in dab
            and "dev-aws:" in dab
            and "dev-gcp:" in dab
            and "adb-0000000000000000" not in dab
        ):
            passed.append("dab_uc_compute_configured")
        else:
            errors.append(
                "databricks.yml debe configurar job_clusters con USER_ISOLATION, targets dev-azure/dev-aws/dev-gcp y sin host placeholder."
            )

        if TOKEN_LEAK_RE.search(dab):
            errors.append("[OWASP A02] Secreto/token detectado en databricks.yml.")

    notebooks_dir = project_root / "notebooks"
    if notebooks_dir.exists():
        nb_texts: dict[str, str] = {}
        for nb in sorted(notebooks_dir.glob("*.py")):
            txt = nb.read_text(encoding="utf-8")
            nb_texts[nb.name] = txt
            if TOKEN_LEAK_RE.search(txt):
                errors.append(f"[OWASP A02] Secreto/token detectado en notebook '{nb.name}'.")
            code_lines = [ln for ln in txt.splitlines() if not ln.lstrip().startswith("#")]
            if any("input_file_name(" in ln for ln in code_lines):
                errors.append(
                    f"Notebook '{nb.name}' usa input_file_name() (incompatible con Unity Catalog Shared); usar _metadata.file_path."
                )
        silver_nb = nb_texts.get("02_silver_cleaning.py", "")
        gold_nb = nb_texts.get("03_gold_aggregations.py", "")
        if silver_nb and gold_nb:
            silver_ok = (
                "try_cast" in silver_nb
                and "try_to_date" in silver_nb
                and "rejection_reason" in silver_nb
                and "MERGE INTO" in silver_nb
                and "startswith(\"***@\")" in silver_nb
            )
            gold_ok = "daily_sales_summary" in gold_nb and "category_performance" in gold_nb
            if silver_ok and gold_ok:
                passed.append("notebooks_uc_and_ansi_safe")
            else:
                errors.append(
                    "Notebooks Silver/Gold deben usar try_cast/try_to_date, SQL MERGE INTO, guardia ***@, y tablas Gold canónicas."
                )

    return GovernanceReport(is_valid=(len(errors) == 0), checks_passed=passed, errors=errors)
