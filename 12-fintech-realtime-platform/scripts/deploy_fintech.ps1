<#
.SYNOPSIS
    Levanta Kafka + Flink en local (Podman/Docker Compose) o aplica DDL en Google BigQuery / Amazon Redshift.
.DESCRIPTION
    Valida estrictamente todos los parámetros mediante [ValidatePattern] (prevención CWE-78) y
    no acepta credenciales hardcodeadas (Redshift lee PGPASSWORD desde entorno con PGSSLMODE=require).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(local-compose|bigquery-ddl|redshift-ddl)$')]
    [string]$Target,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(docker|podman)$')]
    [string]$ContainerCli = "podman",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[a-z][a-z0-9-]{4,28}[a-z0-9]$')]
    [string]$GcpProjectId = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z0-9-]{2,32}$')]
    [string]$BqLocation = "US",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')]
    [string]$BqDataset = "fintech_realtime",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[A-Za-z0-9.-]{3,253}$')]
    [string]$RedshiftHost = "",

    [Parameter(Mandatory = $false)]
    [ValidateRange(1, 65535)]
    [int]$RedshiftPort = 5439,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')]
    [string]$RedshiftDb = "fintech",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[A-Za-z_][A-Za-z0-9_]{1,62}$')]
    [string]$RedshiftUser = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')]
    [string]$RedshiftSchema = "fintech_realtime"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Target -eq "local-compose") {
    Write-Host "[Fintech Platform] Validando compose.yaml (Kafka KRaft + Flink con conector Kafka)..."
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") config | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "compose.yaml inválido." }
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") up -d --build
    if ($LASTEXITCODE -ne 0) { throw "No se pudo levantar Kafka + Flink." }
    Write-Host "[Fintech Platform] Flink UI disponible en http://127.0.0.1:8081 | Kafka en 127.0.0.1:9092"
    exit 0
}

if ($Target -eq "bigquery-ddl") {
    if ([string]::IsNullOrWhiteSpace($GcpProjectId)) {
        throw "Para Target='bigquery-ddl' debés indicar -GcpProjectId."
    }

    Write-Host "[Fintech Platform] Asegurando dataset $BqDataset en $GcpProjectId ($BqLocation)..."
    & bq --project_id=$GcpProjectId --location=$BqLocation mk --dataset --force "${GcpProjectId}:${BqDataset}" | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "No se pudo asegurar el dataset BigQuery '$BqDataset'." }

    $DdlPath = Join-Path $ProjectRoot "sql\01_bigquery_redshift_ddl.sql"
    $ddlContent = (Get-Content $DdlPath -Raw).Replace("fintech_realtime", $BqDataset)
    Write-Host "[Fintech Platform] Aplicando DDL BigQuery en proyecto $GcpProjectId ($BqLocation)..."
    $ddlContent | & bq query --project_id=$GcpProjectId --location=$BqLocation --use_legacy_sql=false
    if ($LASTEXITCODE -ne 0) { throw "Error aplicando DDL en BigQuery." }
    Write-Host "[Fintech Platform] DDL BigQuery aplicado correctamente en '$BqDataset'."
    exit 0
}

if ([string]::IsNullOrWhiteSpace($RedshiftHost) -or [string]::IsNullOrWhiteSpace($RedshiftUser)) {
    throw "Para Target='redshift-ddl' debés indicar -RedshiftHost y -RedshiftUser (y exportar PGPASSWORD en entorno)."
}
if ([string]::IsNullOrWhiteSpace($env:PGPASSWORD)) {
    throw "Definí la variable de entorno PGPASSWORD antes de ejecutar Target='redshift-ddl'."
}

$RedshiftDdlPath = Join-Path $ProjectRoot "sql\03_redshift_ddl.sql"
$rsDdlContent = (Get-Content $RedshiftDdlPath -Raw).Replace("fintech_realtime", $RedshiftSchema)
$env:PGSSLMODE = "require"
Write-Host "[Fintech Platform] Aplicando DDL Amazon Redshift (TLS require, schema=$RedshiftSchema) en $RedshiftHost`:$RedshiftPort/$RedshiftDb ..."
$rsDdlContent | & psql -h $RedshiftHost -p $RedshiftPort -d $RedshiftDb -U $RedshiftUser -v ON_ERROR_STOP=1
if ($LASTEXITCODE -ne 0) { throw "Error aplicando DDL en Amazon Redshift." }
Write-Host "[Fintech Platform] DDL Amazon Redshift aplicado correctamente en '$RedshiftSchema'."
