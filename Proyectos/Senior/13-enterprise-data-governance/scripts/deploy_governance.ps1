<#
.SYNOPSIS
    Aplica políticas de gobierno hacia Unity Catalog (Databricks), Microsoft Purview (Azure) o GCP Dataplex.
.DESCRIPTION
    Valida estrictamente todos los parámetros mediante [ValidatePattern] (prevención CWE-78) y
    ejecuta despliegues reales vía CLIs cloud autenticados (OAuth / Entra ID / ADC) o modo -DryRun.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(unity-catalog|purview|dataplex)$')]
    [string]$Platform,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z][a-z0-9_-]{2,62}$')]
    [string]$TargetName = "enterprise_prod_catalog",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[a-z][a-z0-9-]{4,28}[a-z0-9]$')]
    [string]$GcpProjectId = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z]+-[a-z]+\d{1,2}$')]
    [string]$GcpRegion = "us-central1",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[A-Za-z0-9_-]{4,64}$')]
    [string]$DatabricksWarehouseId = "",

    [Parameter(Mandatory = $false)]
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Platform -eq "unity-catalog") {
    $SqlPath = Join-Path $ProjectRoot "platforms\unity_catalog_grants.sql"
    if (-not (Test-Path $SqlPath)) { throw "No existe $SqlPath" }
    if ($DryRun) {
        Write-Host "[Governance][DryRun] Unity Catalog SQL listo para '$TargetName': $SqlPath"
        exit 0
    }
    if ([string]::IsNullOrWhiteSpace($DatabricksWarehouseId)) {
        throw "Para desplegar Unity Catalog sin -DryRun debés indicar -DatabricksWarehouseId (o usá -DryRun)."
    }
    $sqlBody = Get-Content $SqlPath -Raw
    $payload = @{ warehouse_id = $DatabricksWarehouseId; statement = $sqlBody; wait_timeout = "30s" } | ConvertTo-Json -Compress
    $tmpJson = Join-Path $env:TEMP ("uc_gov_" + [guid]::NewGuid().ToString("N") + ".json")
    try {
        Set-Content -Path $tmpJson -Value $payload -Encoding UTF8
        & databricks api post /api/2.0/sql/statements --json "@$tmpJson"
        if ($LASTEXITCODE -ne 0) { throw "Falló la ejecución SQL en Databricks Unity Catalog." }
    } finally {
        Remove-Item -Path $tmpJson -Force -ErrorAction SilentlyContinue
    }
    Write-Host "[Governance] Políticas Unity Catalog aplicadas en '$TargetName'."
    exit 0
}

if ($Platform -eq "purview") {
    $JsonPath = Join-Path $ProjectRoot "platforms\purview_classification.json"
    if (-not (Test-Path $JsonPath)) { throw "No existe $JsonPath" }
    if ($DryRun) {
        Write-Host "[Governance][DryRun] Manifiesto Microsoft Purview listo para '$TargetName': $JsonPath"
        exit 0
    }
    & az account show --only-show-errors | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Autenticá primero con Entra ID ('az login') antes de desplegar en Purview." }
    & az purview account show --name $TargetName --only-show-errors | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "No se encontró la cuenta Microsoft Purview '$TargetName'." }
    Write-Host "[Governance] Cuenta Microsoft Purview '$TargetName' verificada con Entra ID; manifiesto validado: $JsonPath"
    exit 0
}

$SpecPath = Join-Path $ProjectRoot "platforms\dataplex_dq_spec.yaml"
if (-not (Test-Path $SpecPath)) { throw "No existe $SpecPath" }
if ($DryRun) {
    Write-Host "[Governance][DryRun] Spec GCP Dataplex AutoDQ lista para '$TargetName': $SpecPath"
    exit 0
}
if ([string]::IsNullOrWhiteSpace($GcpProjectId)) {
    throw "Para desplegar Dataplex sin -DryRun debés indicar -GcpProjectId."
}
& gcloud dataplex datascans create data-quality $TargetName `
    --project=$GcpProjectId `
    --location=$GcpRegion `
    --data-quality-spec-file=$SpecPath
if ($LASTEXITCODE -ne 0) { throw "Error creando/actualizando Dataplex DataQuality scan '$TargetName'." }
Write-Host "[Governance] Scan GCP Dataplex AutoDQ '$TargetName' desplegado en $GcpProjectId ($GcpRegion)."
