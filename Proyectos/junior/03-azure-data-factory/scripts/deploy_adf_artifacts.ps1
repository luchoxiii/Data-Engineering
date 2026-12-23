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
    [ValidatePattern('^[A-Za-z0-9_-]{1,128}$')][string]$SqlDatabaseName = "sqldb-retail-dw",
    [switch]$SkipSqlSchemaDeploy,
    [switch]$KeepTriggerStopped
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
$SqlSchemaPath = Join-Path $ProjectRoot "sql\01_schema_azure_sql.sql"
$TmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("adf_deploy_" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $TmpDir -Force | Out-Null

try {
    Invoke-Az @("extension", "add", "--name", "datafactory", "--only-show-errors", "--yes") | Out-Null

    # 0. Desplegar y verificar el esquema SQL en Azure SQL Database (adf.stg_sales, adf.sales_curated, adf.usp_merge_sales_from_staging)
    if (-not $SkipSqlSchemaDeploy) {
        if (-not (Test-Path $SqlSchemaPath)) {
            throw "No se encontró el script de esquema SQL requerido: $SqlSchemaPath"
        }
        $sqlcmdExe = Get-Command sqlcmd -ErrorAction SilentlyContinue
        if (-not $sqlcmdExe) {
            throw "Falta 'sqlcmd' en PATH para desplegar y verificar sql/01_schema_azure_sql.sql contra $SqlServerFqdn/$SqlDatabaseName (instale go-sqlcmd o ejecute con -SkipSqlSchemaDeploy solo tras verificar el esquema manualmente)."
        }
        Write-Host "==> Desplegando esquema SQL (Entra ID) en $SqlServerFqdn / $SqlDatabaseName ..."
        & $sqlcmdExe.Source -S $SqlServerFqdn -d $SqlDatabaseName --authentication-method=ActiveDirectoryDefault -b -i $SqlSchemaPath
        if ($LASTEXITCODE -ne 0) {
            throw "Falló el despliegue de sql/01_schema_azure_sql.sql (exit=$LASTEXITCODE)."
        }
        $grantSql = "IF DATABASE_PRINCIPAL_ID(N'$DataFactoryName') IS NULL BEGIN CREATE USER [$DataFactoryName] FROM EXTERNAL PROVIDER; END; GRANT SELECT, INSERT, UPDATE, DELETE, EXECUTE ON SCHEMA::adf TO [$DataFactoryName];"
        Write-Host "==> Asegurando permisos SQL de minimo privilegio para Managed Identity de ADF '$DataFactoryName'..."
        & $sqlcmdExe.Source -S $SqlServerFqdn -d $SqlDatabaseName --authentication-method=ActiveDirectoryDefault -b -Q $grantSql
        if ($LASTEXITCODE -ne 0) {
            throw "Falló la concesión de permisos SQL a la Managed Identity de ADF '$DataFactoryName' (exit=$LASTEXITCODE)."
        }
        $verifySql = "SET NOCOUNT ON; SELECT CASE WHEN OBJECT_ID('adf.stg_sales','U') IS NOT NULL AND OBJECT_ID('adf.sales_curated','U') IS NOT NULL AND OBJECT_ID('adf.sales_quarantine','U') IS NOT NULL AND OBJECT_ID('adf.pipeline_runs','U') IS NOT NULL AND OBJECT_ID('adf.usp_merge_sales_from_staging','P') IS NOT NULL AND DATABASE_PRINCIPAL_ID(N'$DataFactoryName') IS NOT NULL THEN 'SCHEMA_OK' ELSE 'SCHEMA_MISSING' END;"
        $verifyOut = (& $sqlcmdExe.Source -S $SqlServerFqdn -d $SqlDatabaseName --authentication-method=ActiveDirectoryDefault -h -1 -W -b -Q $verifySql) -join "`n"
        if ($LASTEXITCODE -ne 0 -or $verifyOut -notmatch 'SCHEMA_OK') {
            throw "Verificación de esquema/permisos Azure SQL fallida: faltan tablas, SP adf.usp_merge_sales_from_staging o usuario MI '$DataFactoryName' ($verifyOut)."
        }
        Write-Host "==> Esquema y permisos Azure SQL verificados correctamente (SCHEMA_OK)."
    }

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

    # 4. Trigger (publicar y activar en estado Started salvo que se solicite explícitamente -KeepTriggerStopped)
    $tr = Get-Content (Join-Path $AdfDir "triggers\tr_daily_sales_ingestion.json") -Raw -Encoding UTF8 | ConvertFrom-Json
    $trPath = Join-Path $TmpDir "tr_props.json"
    ($tr.properties | ConvertTo-Json -Depth 20) | Set-Content -Path $trPath -Encoding UTF8
    Write-Host "==> Publicando Trigger: $($tr.name)"
    Invoke-Az @("datafactory", "trigger", "create", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--trigger-name", $tr.name, "--properties", "@$trPath") | Out-Null

    if (-not $KeepTriggerStopped) {
        Write-Host "==> Iniciando Trigger programado: $($tr.name)"
        Invoke-Az @("datafactory", "trigger", "start", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--name", $tr.name) | Out-Null
        $state = (Invoke-Az @("datafactory", "trigger", "show", "--resource-group", $ResourceGroup, "--factory-name", $DataFactoryName, "--name", $tr.name, "--query", "properties.runtimeState", "-o", "tsv") | Out-String).Trim()
        if ($state -ne "Started") {
            throw "El trigger '$($tr.name)' no quedó en estado Started (estado actual: '$state')."
        }
        Write-Host "==> Trigger '$($tr.name)' activo (runtimeState=Started)."
    }

    Write-Host "Todos los artefactos ADF y el esquema SQL fueron desplegados y verificados en '$DataFactoryName'."
} finally {
    if (Test-Path $TmpDir) { Remove-Item -Recurse -Force $TmpDir }
}
