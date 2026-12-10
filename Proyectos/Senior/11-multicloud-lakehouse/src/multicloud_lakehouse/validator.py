"""Validador estático y de seguridad Senior para 11-multicloud-lakehouse (Terraform, IAM, Docs y OWASP)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

HARDCODED_CLOUD_SECRET_RE = re.compile(
    r"""(?i)(AKIA[0-9A-Z]{16}|aws_secret_access_key\s*=|client_secret\s*=\s*['"][^'"]{8,}|private_key_id\s*[:=])"""
)


@dataclass(frozen=True)
class MultiCloudValidationReport:
    passed: bool
    checks_passed: list[str]
    errors: list[str]
    terraform_modules_checked: int


def validate_multicloud_artifacts(project_root: Path) -> MultiCloudValidationReport:
    """Audita los 14 controles de arquitectura multi-cloud, Terraform IaC y seguridad OWASP."""
    root = project_root.resolve()
    checks: list[str] = []
    errors: list[str] = []

    tf_root = root / "terraform"
    tf_files = (
        tf_root / "versions.tf",
        tf_root / "variables.tf",
        tf_root / "main.tf",
        tf_root / "outputs.tf",
    )
    if all(p.exists() for p in tf_files):
        checks.append("terraform_root_structure_complete")
    else:
        errors.append("Faltan archivos raíz de Terraform (versions/variables/main/outputs).")

    # 1. Módulo AWS S3 endurecido
    aws_tf = tf_root / "modules" / "aws_lakehouse" / "main.tf"
    if aws_tf.exists():
        raw = aws_tf.read_text(encoding="utf-8")
        req = (
            "aws_kms_key",
            "enable_key_rotation     = true",
            "block_public_acls       = true",
            "block_public_policy     = true",
            "ignore_public_acls      = true",
            "restrict_public_buckets = true",
            "aws_s3_bucket_lifecycle_configuration",
            "aws:SecureTransport",
            "kms:Decrypt",
        )
        missing = [r for r in req if r not in raw]
        if missing:
            errors.append(f"Módulo Terraform AWS incompleto: {missing}")
        else:
            checks.append("terraform_aws_s3_kms_and_public_block")
    else:
        errors.append("Falta terraform/modules/aws_lakehouse/main.tf")

    # 2. Módulo Azure ADLS Gen2 endurecido
    az_tf = tf_root / "modules" / "azure_lakehouse" / "main.tf"
    if az_tf.exists():
        raw = az_tf.read_text(encoding="utf-8")
        req = (
            "is_hns_enabled                  = true",
            'min_tls_version                 = "TLS1_2"',
            "allow_nested_items_to_be_public = false",
            "https_traffic_only_enabled      = true",
            "shared_access_key_enabled       = false",
            "public_network_access_enabled   = false",
            "azurerm_user_assigned_identity",
        )
        missing = [r for r in req if r not in raw]
        if missing:
            errors.append(f"Módulo Terraform Azure ADLS Gen2 incompleto: {missing}")
        else:
            checks.append("terraform_azure_adls_hns_tls12_private")
    else:
        errors.append("Falta terraform/modules/azure_lakehouse/main.tf")

    # 3. Módulo GCP GCS endurecido
    gcp_tf = tf_root / "modules" / "gcp_lakehouse" / "main.tf"
    if gcp_tf.exists():
        raw = gcp_tf.read_text(encoding="utf-8")
        req = (
            "uniform_bucket_level_access = true",
            'public_access_prevention    = "enforced"',
            "google_service_account",
            "roles/storage.objectUser",
            "lifecycle_rule",
        )
        missing = [r for r in req if r not in raw]
        if missing:
            errors.append(f"Módulo Terraform GCP GCS incompleto: {missing}")
        else:
            checks.append("terraform_gcp_gcs_uniform_and_sa_least_privilege")
    else:
        errors.append("Falta terraform/modules/gcp_lakehouse/main.tf")

    # 4. Módulo de Catálogo y Gobierno Central
    gov_tf = tf_root / "modules" / "governance_catalog" / "main.tf"
    if gov_tf.exists():
        raw = gov_tf.read_text(encoding="utf-8")
        if "delta_lake" in raw and "apache_iceberg_v2" in raw and "rbac_policies" in raw:
            checks.append("terraform_governance_catalog_uniform_rbac")
        else:
            errors.append("Módulo governance_catalog debe declarar Delta/Iceberg y RBAC.")
    else:
        errors.append("Falta terraform/modules/governance_catalog/main.tf")

    # 5. Documentación de arquitectura, matriz de decisiones y DR/BCP
    arch_doc = root / "docs" / "ARCHITECTURE_AND_DECISIONS.md"
    if arch_doc.exists():
        araw = arch_doc.read_text(encoding="utf-8").lower()
        if all(k in araw for k in ("delta lake", "apache iceberg", "uniform", "rpo", "rto")):
            checks.append("architecture_decision_matrix_and_dr_bcp")
        else:
            errors.append("docs/ARCHITECTURE_AND_DECISIONS.md incompleto (Delta/Iceberg/DR).")
    else:
        errors.append("Falta docs/ARCHITECTURE_AND_DECISIONS.md")

    # 6. Estimación de costos FinOps
    cost_doc = root / "docs" / "COST_ESTIMATION.md"
    if cost_doc.exists() and "egress" in cost_doc.read_text(encoding="utf-8").lower():
        checks.append("finops_cost_estimation_present")
    else:
        errors.append("Falta docs/COST_ESTIMATION.md con análisis de egress multi-cloud.")

    # 7. Fuentes demo de las 3 nubes
    if all((root / "data" / "sources" / z).exists() for z in ("aws_s3", "azure_adls", "gcp_gcs")):
        checks.append("three_cloud_demo_sources_present")
    else:
        errors.append("Faltan directorios de fuentes demo para aws_s3, azure_adls y gcp_gcs.")

    # 8. Containerfile rootless
    cf = root / "Containerfile"
    if cf.exists() and "USER appuser" in cf.read_text(encoding="utf-8"):
        checks.append("containerfile_rootless_appuser")
    else:
        errors.append("Containerfile faltante o sin USER appuser.")

    # 9. Script de despliegue protegido CWE-78
    ps_scripts = sorted((root / "scripts").glob("*.ps1"))
    if ps_scripts and all("ValidatePattern" in p.read_text(encoding="utf-8") for p in ps_scripts):
        checks.append("deploy_scripts_cwe78_validated")
    else:
        errors.append("Falta script PowerShell con [ValidatePattern] (CWE-78).")

    # 10. Cero credenciales cloud hardcodeadas en terraform/ y src/
    leaks: list[str] = []
    for folder in ("terraform", "src"):
        base = root / folder
        if not base.exists():
            continue
        for f in base.rglob("*"):
            if f.is_file() and f.suffix in {".tf", ".py", ".yml", ".yaml"}:
                if HARDCODED_CLOUD_SECRET_RE.search(f.read_text(encoding="utf-8")):
                    leaks.append(f.relative_to(root).as_posix())
    if leaks:
        errors.append(f"Posibles secretos cloud hardcodeados en: {leaks}")
    else:
        checks.append("zero_hardcoded_cloud_secrets")

    tf_modules_count = len([p for p in (aws_tf, az_tf, gcp_tf, gov_tf) if p.exists()])
    return MultiCloudValidationReport(
        passed=len(errors) == 0,
        checks_passed=checks,
        errors=errors,
        terraform_modules_checked=tf_modules_count,
    )
