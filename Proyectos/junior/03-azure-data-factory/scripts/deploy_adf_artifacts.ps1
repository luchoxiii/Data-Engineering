<#
.SYNOPSIS
    Despliega todos los artefactos declarativos (adf/) hacia Azure Data Factory usando Azure CLI,
    inyectando los nombres reales de Storage Account, Key Vault y Azure SQL.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9._()-]{1,90}$')][string]$ResourceGroup,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z0-9][A-Za-z0-9-]{1,61}[A-Za-z0-9]$')][string]$DataFactoryName,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9]{3,24}$')][string]$StorageAccount,
    [Parameter(Mandatory = $true)][ValidatePattern('^[A-Za-z][A-Za-z0-9-]{1,22}[A-Za-z0-9]$')][string]$KeyVaultName,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9.-]{2,120}$')][string]$SqlServerFqdn,
    [ValidatePattern('^[A-Za-z0-9_-]{1,128}$')][string]$SqlDatabaseName = "sqldb-retail-dw"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Invoke-Az {
    param([Parameter(Mandatory = $true)][string[]]$ArgsList)
    $out = & az @ArgsList
    if ($LASTEXITCODE -ne 0) {
        throw "Error ejecutando 'az $($ArgsList -join ' ')' (exit=$LASTEXITCODE)"
    }
    return $out
}

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$AdfDir = Join-Path $ProjectRoot "adf"
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("adf_deploy_" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $TmpDir -Force | Out-Null

try {
    Invoke-Az @("extension", "add", "--name", "datafactory", "--only-show-errors", "--yes") | Out-Null

    # 1. Linked Services (inyectando defaultValues reales y enviando solo el bloque 'properties')
    foreach ($lsFile in @("ls_key_vault.json", "ls_adls_gen2.json", "ls_azure_sql.json")) {
        $obj = Get-Content (Join-Path $AdfDir "linked_services\$lsFile") -Raw -Encoding UTF8 | ConvertFrom-Json
        if ($obj.name -eq "ls_adls_gen2") { $obj.properties.parameters.storageAccountName.defaultValue = $StorageAccount }
        if ($obj.name -eq "ls_key_vault") { $obj.properties.parameters.keyVaultName.defaultValue = $KeyVaultName }
        if ($obj.name -eq "ls_azure_sql") {
            $obj.properties.parameters.sqlServerFqdn.defaultValue = $SqlServerFqdn
            $obj.properties.parameters.databaseName.defaultValue = $SqlDatabaseName
        }
        $propPath = Join-Path $TmpDir "$($obj.name)_props.json"
        ($obj.properties | ConvertTo-Json -Depth 20) | Set-Content -Path $propPath -Encoding UTF8
        Write-Host "==> Publicando Linked Service: $($obj.name)"
        Invoke-Az @("datafactory", "linked-service", "create", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--linked-service-name", $obj.name, "--properties", "@$propPath") | Out-Null
    }

    # 2. Datasets
    foreach ($dsFile in @("ds_source_sales_csv.json", "ds_adls_sales_raw.json", "ds_azure_sql_stg_sales.json")) {
        $obj = Get-Content (Join-Path $AdfDir "datasets\$dsFile") -Raw -Encoding UTF8 | ConvertFrom-Json
        $propPath = Join-Path $TmpDir "$($obj.name)_props.json"
        ($obj.properties | ConvertTo-Json -Depth 20) | Set-Content -Path $propPath -Encoding UTF8
        Write-Host "==> Publicando Dataset: $($obj.name)"
        Invoke-Az @("datafactory", "dataset", "create", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--dataset-name", $obj.name, "--properties", "@$propPath") | Out-Null
    }

    # 3. Pipeline
    $pl = Get-Content (Join-Path $AdfDir "pipelines\pl_ingest_sales_to_sql.json") -Raw -Encoding UTF8 | ConvertFrom-Json
    $plPath = Join-Path $TmpDir "pl_props.json"
    ($pl.properties | ConvertTo-Json -Depth 30) | Set-Content -Path $plPath -Encoding UTF8
    Write-Host "==> Publicando Pipeline: $($pl.name)"
    Invoke-Az @("datafactory", "pipeline", "create", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--name", $pl.name, "--pipeline", "@$plPath") | Out-Null

    # 4. Trigger (en estado Stopped por defecto para evitar costos inesperados)
    $tr = Get-Content (Join-Path $AdfDir "triggers\tr_daily_sales_ingestion.json") -Raw -Encoding UTF8 | ConvertFrom-Json
    $trPath = Join-Path $TmpDir "tr_props.json"
    ($tr.properties | ConvertTo-Json -Depth 20) | Set-Content -Path $trPath -Encoding UTF8
    Write-Host "==> Publicando Trigger: $($tr.name)"
    Invoke-Az @("datafactory", "trigger", "create", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--trigger-name", $tr.name, "--properties", "@$trPath") | Out-Null

    Write-Host "Todos los artefactos ADF fueron desplegados correctamente en '$DataFactoryName'."
} finally {
    if (Test-Path $TmpDir) { Remove-Item -Recurse -Force $TmpDir }
}
