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
        artifacts[name] = data

    return artifacts


def validate_adf_directory(adf_dir: Path) -> ValidationReport:
    """Valida integridad referencial y controles OWASP de todos los artefactos ADF."""
    errors: list[str] = []

    linked_services = _load_folder(adf_dir / "linked_services", errors)
    datasets = _load_folder(adf_dir / "datasets", errors)
    pipelines = _load_folder(adf_dir / "pipelines", errors)
    triggers = _load_folder(adf_dir / "triggers", errors)

    # Controles OWASP A02 sobre Linked Services
    for ls_name, ls in linked_services.items():
        props = ls.get("properties", {})
        ls_type = props.get("type")
        type_props = props.get("typeProperties", {})
        if ls_type == "AzureSqlDatabase":
            if type_props.get("encrypt") != "mandatory":
                errors.append(f"[OWASP A02] Linked Service '{ls_name}' debe exigir encrypt='mandatory'.")
            if type_props.get("trustServerCertificate") is not False:
                errors.append(
                    f"[OWASP A02] Linked Service '{ls_name}' debe fijar trustServerCertificate=false."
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

    # Integridad referencial: Triggers -> Pipelines
    for tr_name, tr in triggers.items():
        for pl_entry in tr.get("properties", {}).get("pipelines", []):
            pl_ref = pl_entry.get("pipelineReference", {}).get("referenceName")
            if pl_ref not in pipelines:
                errors.append(
                    f"Trigger '{tr_name}' referencia un pipeline inexistente: '{pl_ref}'."
                )

    return ValidationReport(
        linked_services=sorted(linked_services),
        datasets=sorted(datasets),
        pipelines=sorted(pipelines),
        triggers=sorted(triggers),
        errors=errors,
    )
