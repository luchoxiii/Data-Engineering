"""Pruebas unitarias para el validador estructural y de integridad de artefactos ADF."""

from __future__ import annotations

import json
from pathlib import Path

from adf_integration.adf_validator import validate_adf_directory

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_project_adf_artifacts_are_valid() -> None:
    report = validate_adf_directory(PROJECT_ROOT / "adf")
    assert report.is_valid, f"Errores inesperados en adf/: {report.errors}"
    assert report.linked_services == ["ls_adls_gen2", "ls_azure_sql", "ls_key_vault"]
    assert report.datasets == [
        "ds_adls_sales_raw",
        "ds_azure_sql_stg_sales",
        "ds_source_sales_csv",
    ]
    assert report.pipelines == ["pl_ingest_sales_to_sql"]
    assert report.triggers == ["tr_daily_sales_ingestion"]


def test_validator_catches_broken_dataset_reference(tmp_path: Path) -> None:
    for sub in ("linked_services", "datasets", "pipelines", "triggers"):
        (tmp_path / sub).mkdir()

    (tmp_path / "datasets" / "ds_bad.json").write_text(
        json.dumps(
            {
                "name": "ds_bad",
                "properties": {
                    "linkedServiceName": {"referenceName": "ls_missing"},
                },
            }
        ),
        encoding="utf-8",
    )

    report = validate_adf_directory(tmp_path)
    assert not report.is_valid
    assert any("ls_missing" in err for err in report.errors)


def test_validator_rejects_azure_adf_schema_incompatibilities(tmp_path: Path) -> None:
    for sub in ("linked_services", "datasets", "pipelines", "triggers"):
        (tmp_path / sub).mkdir()

    # 1. AzureBlobFS con authenticationType inválido + expresión sin wrapper Expression
    (tmp_path / "linked_services" / "ls_bad_adls.json").write_text(
        json.dumps(
            {
                "name": "ls_bad_adls",
                "properties": {
                    "type": "AzureBlobFS",
                    "typeProperties": {
                        "url": "@{concat('https://', linkedService().storageAccountName, '.dfs.core.windows.net')}",
                        "authenticationType": "SystemAssignedManagedIdentity",
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    # 2. AzureSqlDatabase sin version='2.0'
    (tmp_path / "linked_services" / "ls_bad_sql.json").write_text(
        json.dumps(
            {
                "name": "ls_bad_sql",
                "properties": {
                    "type": "AzureSqlDatabase",
                    "typeProperties": {
                        "server": "srv.database.windows.net",
                        "database": "db",
                        "encrypt": "mandatory",
                        "trustServerCertificate": False,
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    # 3. StoredProcedure con tipo 'Date' inválido en ADF
    (tmp_path / "pipelines" / "pl_bad.json").write_text(
        json.dumps(
            {
                "name": "pl_bad",
                "properties": {
                    "activities": [
                        {
                            "name": "BadSP",
                            "type": "SqlServerStoredProcedure",
                            "linkedServiceName": {"referenceName": "ls_bad_sql"},
                            "typeProperties": {
                                "storedProcedureName": "[adf].[usp_test]",
                                "storedProcedureParameters": {
                                    "processing_date": {"value": "2025-02-28", "type": "Date"}
                                },
                            },
                        }
                    ]
                },
            }
        ),
        encoding="utf-8",
    )

    report = validate_adf_directory(tmp_path)
    assert not report.is_valid
    assert any("Expression" in e for e in report.errors)
    assert any("authenticationType" in e for e in report.errors)
    assert any("version='2.0'" in e for e in report.errors)
    assert any("tipo inválido 'Date'" in e for e in report.errors)


def test_validator_rejects_stopped_trigger_and_checks_sql_schema(tmp_path: Path) -> None:
    for sub in ("linked_services", "datasets", "pipelines", "triggers"):
        (tmp_path / sub).mkdir()
    (tmp_path / "pipelines" / "pl_ok.json").write_text(
        json.dumps({"name": "pl_ok", "properties": {"activities": [{"name": "A1", "type": "Wait"}]}}),
        encoding="utf-8",
    )
    (tmp_path / "triggers" / "tr_stopped.json").write_text(
        json.dumps(
            {
                "name": "tr_stopped",
                "properties": {
                    "runtimeState": "Stopped",
                    "type": "ScheduleTrigger",
                    "pipelines": [{"pipelineReference": {"referenceName": "pl_ok", "type": "PipelineReference"}}],
                },
            }
        ),
        encoding="utf-8",
    )
    report = validate_adf_directory(tmp_path)
    assert not report.is_valid
    assert any("detenido" in e and "Started" in e for e in report.errors)


def test_validator_rejects_open_sql_firewall_missing_mi_grant_and_unsafe_decimal(tmp_path: Path) -> None:
    adf_dir = tmp_path / "adf"
    for sub in ("linked_services", "datasets", "pipelines", "triggers"):
        (adf_dir / sub).mkdir(parents=True)
    (tmp_path / "sql").mkdir()
    (tmp_path / "scripts").mkdir()

    (adf_dir / "pipelines" / "pl_ok.json").write_text(
        json.dumps({"name": "pl_ok", "properties": {"activities": [{"name": "A1", "type": "Wait"}]}}),
        encoding="utf-8",
    )
    (tmp_path / "sql" / "01_schema_azure_sql.sql").write_text(
        "adf.stg_sales adf.sales_curated adf.sales_quarantine adf.pipeline_runs",
        encoding="utf-8",
    )
    (tmp_path / "scripts" / "setup_azure.ps1").write_text(
        "az sql server firewall-rule create --start-ip-address 0.0.0.0 --end-ip-address 0.0.0.0\n",
        encoding="utf-8",
    )

    report = validate_adf_directory(adf_dir)
    assert not report.is_valid
    assert any("0.0.0.0" in e for e in report.errors)
    assert any("FROM EXTERNAL PROVIDER" in e for e in report.errors)
    assert any("DECIMAL(14,2)" in e for e in report.errors)
