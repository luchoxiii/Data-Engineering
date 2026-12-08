<#
.SYNOPSIS
    Valida y planifica/aplica módulos Terraform del Lakehouse Multi-Cloud (AWS + Azure + GCP).
.DESCRIPTION
    Aplica validación estricta por allowlist (CWE-78) y exige autenticación federada (sin credenciales en CLI).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(validate|plan|apply)$')]
    [string]$Action,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(dev|staging|prod)$')]
    [string]$Environment = "prod"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$TfDir = Join-Path $ProjectRoot "terraform"

Write-Host "[Multi-Cloud Lakehouse] Ejecutando terraform $Action (env=$Environment)..."
Push-Location $TfDir
try {
    & terraform init -backend=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init falló." }

    if ($Action -eq "validate") {
        & terraform validate
        if ($LASTEXITCODE -ne 0) { throw "terraform validate falló." }
    } elseif ($Action -eq "plan") {
        & terraform plan -var="environment=$Environment"
        if ($LASTEXITCODE -ne 0) { throw "terraform plan falló." }
    } else {
        & terraform apply -var="environment=$Environment"
        if ($LASTEXITCODE -ne 0) { throw "terraform apply falló." }
    }
} finally {
    Pop-Location
}
Write-Host "[Multi-Cloud Lakehouse] Operación Terraform '$Action' finalizada correctamente."
