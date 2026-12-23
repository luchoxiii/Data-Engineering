"""Validador estructural y de seguridad OWASP para artefactos JSON de Azure Data Factory."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

FORBIDDEN_SECRET_KEYS: frozenset[str] = frozenset(
    {
        "password",
        "accountkey",
        "sastoken",
        "sasuri",
        "serviceprincipalkey",
        "encryptedcredential",
        "accesskey",
        "clientsecret",
    }
)

SECRET_CONNSTR_PATTERN = re.compile(
    r"(password|pwd|accountkey|sharedaccesssignature)\s*=", re.IGNORECASE
)
VALID_SP_PARAM_TYPES: frozenset[str] = frozenset(
    {"String", "Int", "Int64", "Single", "Double", "Decimal", "Guid", "Boolean", "DateTime"}
)
RAW_ADF_EXPR_RE = re.compile(r"^@(?:\{|concat\(|pipeline\(|dataset\(|linkedService\(|trigger\(|formatDateTime\()")


@dataclass(frozen=True)
class ValidationReport:
    linked_services: list[str]
    datasets: list[str]
    pipelines: list[str]
    triggers: list[str]
    errors: list[str]

    @property
    def is_valid(self) -> bool:
        return len(self.errors) == 0


def _scan_for_hardcoded_secrets(obj: Any, path: str, errors: list[str]) -> None:
    """Escanea recursivamente JSON de ADF para bloquear secretos hardcodeados (OWASP A02)."""
    if isinstance(obj, dict):
        for key, value in obj.items():
            full_path = f"{path}.{key}"
            if key.lower() in FORBIDDEN_SECRET_KEYS:
                if not (isinstance(value, dict) and value.get("type") == "AzureKeyVaultSecret"):
                    errors.append(
                        f"[OWASP A02] Secreto potencialmente hardcodeado en '{full_path}' "
                        f"(use Managed Identity o AzureKeyVaultSecret)."
                    )
            if isinstance(value, str) and SECRET_CONNSTR_PATTERN.search(value):
                errors.append(
                    f"[OWASP A02] Cadena de conexión con credencial en claro detectada en '{full_path}'."
                )
            _scan_for_hardcoded_secrets(value, full_path, errors)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _scan_for_hardcoded_secrets(item, f"{path}[{idx}]", errors)


def _scan_raw_expressions(obj: Any, path: str, errors: list[str]) -> None:
    """Detecta expresiones dinámicas ADF sin envolver en `{value, type: 'Expression'}` (fallan en Azure real)."""
    if isinstance(obj, dict):
        if obj.get("type") == "Expression" and isinstance(obj.get("value"), str):
            return
        for key, value in obj.items():
            full_path = f"{path}.{key}"
            if isinstance(value, str) and RAW_ADF_EXPR_RE.match(value.strip()):
                errors.append(
                    f"[ADF Schema] Expresión dinámica sin objeto Expression en '{full_path}': '{value}'."
                )
            else:
                _scan_raw_expressions(value, full_path, errors)
    elif isinstance(obj, list):
        for idx, item in enumerate(obj):
            _scan_raw_expressions(item, f"{path}[{idx}]", errors)


def _load_folder(folder: Path, errors: list[str]) -> dict[str, dict[str, Any]]:
    artifacts: dict[str, dict[str, Any]] = {}
    if not folder.exists():
        errors.append(f"Directorio ADF faltante: {folder.name}")
        return artifacts

    for json_file in sorted(folder.glob("*.json")):
        try:
            data = json.loads(json_file.read_text(encoding="utf-8"))
        except Exception as exc:
            errors.append(f"JSON inválido en '{json_file.name}': {exc}")
            continue

        name = data.get("name")
        if not name or "properties" not in data:
            errors.append(f"Artefacto ADF incompleto (falta 'name' o 'properties'): {json_file.name}")
            continue

        _scan_for_hardcoded_secrets(data, json_file.name, errors)
        _scan_raw_expressions(data.get("properties", {}), json_file.name, errors)
        artifacts[name] = data

    return artifacts


def validate_adf_directory(adf_dir: Path) -> ValidationReport:
    """Valida integridad referencial y controles OWASP de todos los artefactos ADF."""
    errors: list[str] = []

    linked_services = _load_folder(adf_dir / "linked_services", errors)
    datasets = _load_folder(adf_dir / "datasets", errors)
    pipelines = _load_folder(adf_dir / "pipelines", errors)
    triggers = _load_folder(adf_dir / "triggers", errors)

    # Controles OWASP A02 y compatibilidad de esquema real de Azure Data Factory sobre Linked Services
    for ls_name, ls in linked_services.items():
        props = ls.get("properties", {})
        ls_type = props.get("type")
        type_props = props.get("typeProperties", {})
        if ls_type == "AzureSqlDatabase":
            if props.get("version") != "2.0" and "connectionString" not in type_props:
                errors.append(
                    f"[ADF Schema] Linked Service '{ls_name}' usa server/database sin version='2.0' (requerido en Azure)."
                )
            if type_props.get("encrypt") != "mandatory":
                errors.append(f"[OWASP A02] Linked Service '{ls_name}' debe exigir encrypt='mandatory'.")
            if type_props.get("trustServerCertificate") is not False:
                errors.append(
                    f"[OWASP A02] Linked Service '{ls_name}' debe fijar trustServerCertificate=false."
                )
        if ls_type == "AzureBlobFS" and "authenticationType" in type_props:
            errors.append(
                f"[ADF Schema] Linked Service '{ls_name}' (AzureBlobFS) no admite 'authenticationType' en ARM/ADF."
            )

    # Integridad referencial: Datasets -> Linked Services
    for ds_name, ds in datasets.items():
        ls_ref = ds.get("properties", {}).get("linkedServiceName", {}).get("referenceName")
        if ls_ref not in linked_services:
            errors.append(
                f"Dataset '{ds_name}' referencia un Linked Service inexistente: '{ls_ref}'."
            )

    # Integridad referencial: Pipelines -> Datasets / Linked Services
    for pl_name, pl in pipelines.items():
        activities = pl.get("properties", {}).get("activities", [])
        if not activities:
            errors.append(f"Pipeline '{pl_name}' no contiene actividades.")
        for act in activities:
            act_name = act.get("name", "<sin_nombre>")
            for ref in act.get("inputs", []) + act.get("outputs", []):
                ds_ref = ref.get("referenceName")
                if ds_ref not in datasets:
                    errors.append(
                        f"Actividad '{pl_name}.{act_name}' referencia dataset inexistente: '{ds_ref}'."
                    )
            val_ds = act.get("typeProperties", {}).get("dataset", {}).get("referenceName")
            if val_ds and val_ds not in datasets:
                errors.append(
                    f"Actividad '{pl_name}.{act_name}' referencia dataset inexistente: '{val_ds}'."
                )
            ls_ref = act.get("linkedServiceName", {}).get("referenceName")
            if ls_ref and ls_ref not in linked_services:
                errors.append(
                    f"Actividad '{pl_name}.{act_name}' referencia Linked Service inexistente: '{ls_ref}'."
                )
            act_type = act.get("type")
            act_tp = act.get("typeProperties", {})
            if act_type == "Copy":
                src_cfg = act_tp.get("source", {})
                sink_cfg = act_tp.get("sink", {})
                if src_cfg.get("type") == "DelimitedTextSource" and "storeSettings" not in src_cfg:
                    errors.append(
                        f"[ADF Schema] Actividad '{pl_name}.{act_name}' DelimitedTextSource requiere 'storeSettings'."
                    )
                if sink_cfg.get("type") == "DelimitedTextSink" and "storeSettings" not in sink_cfg:
                    errors.append(
                        f"[ADF Schema] Actividad '{pl_name}.{act_name}' DelimitedTextSink requiere 'storeSettings'."
                    )
            if act_type == "SqlServerStoredProcedure":
                for p_name, p_spec in act_tp.get("storedProcedureParameters", {}).items():
                    p_type = p_spec.get("type") if isinstance(p_spec, dict) else None
                    if p_type not in VALID_SP_PARAM_TYPES:
                        errors.append(
                            f"[ADF Schema] Parámetro SP '{pl_name}.{act_name}.{p_name}' usa tipo inválido '{p_type}' "
                            f"(permitidos: {sorted(VALID_SP_PARAM_TYPES)})."
                        )

    # Integridad referencial y estado activo de Triggers -> Pipelines
    for tr_name, tr in triggers.items():
        tr_props = tr.get("properties", {})
        if tr_props.get("runtimeState") != "Started":
            errors.append(
                f"[ADF Trigger] Trigger '{tr_name}' está detenido (runtimeState='{tr_props.get('runtimeState')}'); debe estar en 'Started'."
            )
        for pl_entry in tr_props.get("pipelines", []):
            pl_ref = pl_entry.get("pipelineReference", {}).get("referenceName")
            if pl_ref not in pipelines:
                errors.append(
                    f"Trigger '{tr_name}' referencia un pipeline inexistente: '{pl_ref}'."
                )

    # Verificación cruzada con sql/01_schema_azure_sql.sql (cuando existe junto a adf/)
    sql_schema = adf_dir.parent / "sql" / "01_schema_azure_sql.sql"
    if sql_schema.exists():
        sql_txt = sql_schema.read_text(encoding="utf-8")
        for pl_name, pl in pipelines.items():
            for act in pl.get("properties", {}).get("activities", []):
                if act.get("type") == "SqlServerStoredProcedure":
                    sp_raw = str(act.get("typeProperties", {}).get("storedProcedureName", ""))
                    sp_clean = sp_raw.replace("[", "").replace("]", "").strip()
                    if sp_clean and sp_clean not in sql_txt:
                        errors.append(
                            f"[SQL Schema] El SP '{sp_clean}' invocado por '{pl_name}' no está definido en sql/01_schema_azure_sql.sql."
                        )
        for req_obj in ("adf.stg_sales", "adf.sales_curated", "adf.sales_quarantine", "adf.pipeline_runs"):
            if req_obj not in sql_txt:
                errors.append(f"[SQL Schema] Objeto obligatorio '{req_obj}' ausente en sql/01_schema_azure_sql.sql.")
        if "total_amount_overflow" not in sql_txt or "DECIMAL(38, 0)" not in sql_txt:
            errors.append(
                "[SQL Schema] sql/01_schema_azure_sql.sql debe proteger quantity * unit_price contra desbordamiento de DECIMAL(14,2)."
            )

    # Verificación de endurecimiento de aprovisionamiento Azure (cuando existe scripts/setup_azure.ps1)
    setup_ps1 = adf_dir.parent / "scripts" / "setup_azure.ps1"
    if setup_ps1.exists():
        ps1_txt = setup_ps1.read_text(encoding="utf-8")
        if re.search(r"--start-ip-address\s+0\.0\.0\.0", ps1_txt):
            errors.append(
                "[OWASP A05] scripts/setup_azure.ps1 expone Azure SQL con regla firewall 0.0.0.0 (use Managed Private Endpoint o IP explícita)."
            )
        if "FROM EXTERNAL PROVIDER" not in ps1_txt:
            errors.append(
                "[OWASP A01] scripts/setup_azure.ps1 no concede permisos SQL (CREATE USER ... FROM EXTERNAL PROVIDER) a la Managed Identity de ADF."
            )

    return ValidationReport(
        linked_services=sorted(linked_services),
        datasets=sorted(datasets),
        pipelines=sorted(pipelines),
        triggers=sorted(triggers),
        errors=errors,
    )
