<#
.SYNOPSIS
    Despliegue controlado de objetos Snowflake ELT y ejecución OCI del Proyecto 23.
.DESCRIPTION
    Valida parámetros contra CWE-78, audita el blueprint SQL de Snowflake y despliega vía SnowSQL / CLI / contenedor.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(dev|staging|prod)$')]
    [string]$Environment,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(validate|deploy-sql|container-build)$')]
    [string]$Action = "validate",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(docker|podman)$')]
    [string]$ContainerCli = "podman",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(|CHG-[0-9]{4,10}|APR-[A-Za-z0-9_-]{4,32})$')]
    [string]$ApprovalTicket = "",

    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ($Environment -eq "prod" -and $Action -eq "deploy-sql" -and [string]::IsNullOrWhiteSpace($ApprovalTicket)) {
    throw "Bloqueado por gobernanza: Action='deploy-sql' en 'prod' requiere -ApprovalTicket (CHG-xxxx o APR-xxxx)."
}

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$SqlFile = Join-Path $ProjectRoot "sql\01_snowflake_elt_objects.sql"

Write-Host "[snowflake-elt-23] Environment=$Environment | Action=$Action | DryRun=$DryRun"

if ($DryRun) {
    Write-Host "[DRY-RUN] 1. snowflake-elt --validate-snowflake --json-summary"
    Write-Host "[DRY-RUN] 2. snowsql -f $SqlFile -o exit_on_error=true"
    exit 0
}

if ($Action -eq "container-build") {
    & $ContainerCli build -f (Join-Path $ProjectRoot "Containerfile") -t "luchoxiii/snowflake-elt:1.0.0" $ProjectRoot
    if ($LASTEXITCODE -ne 0) { throw "Error construyendo imagen OCI con $ContainerCli." }
    exit 0
}

if (Get-Command snowflake-elt -ErrorAction SilentlyContinue) {
    & snowflake-elt --validate-snowflake --json-summary
    if ($LASTEXITCODE -ne 0) { throw "Falló la validación estática de los objetos Snowflake ELT." }
}

if ($Action -eq "deploy-sql") {
    if ([string]::IsNullOrWhiteSpace($env:SNOWFLAKE_ACCOUNT) -or [string]::IsNullOrWhiteSpace($env:SNOWFLAKE_USER)) {
        throw "Faltan variables SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER para desplegar en Snowflake."
    }
    if (-not (Get-Command snowsql -ErrorAction SilentlyContinue)) {
        throw "SnowSQL CLI no encontrado en PATH."
    }
    & snowsql -f $SqlFile -o exit_on_error=true
    if ($LASTEXITCODE -ne 0) { throw "Error ejecutando blueprint SQL en Snowflake." }
}
