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
    [string]$Environment = "prod",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[A-Za-z0-9._-]{1,128}\.tfvars$')]
    [string]$VarFile = ""
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot
$TfDir = Join-Path $ProjectRoot "terraform"

Write-Host "[Multi-Cloud Lakehouse] Ejecutando terraform $Action (env=$Environment)..."
Push-Location $TfDir
try {
    if ($Action -eq "validate") {
        & terraform init -backend=false -input=false
        if ($LASTEXITCODE -ne 0) { throw "terraform init (-backend=false) falló." }
        & terraform validate
        if ($LASTEXITCODE -ne 0) { throw "terraform validate falló." }
    } else {
        & terraform init -input=false
        if ($LASTEXITCODE -ne 0) { throw "terraform init falló." }
        $tfArgs = @($Action, "-input=false", "-var=environment=$Environment")
        if (-not [string]::IsNullOrWhiteSpace($VarFile)) {
            $resolvedVarFile = Join-Path $TfDir $VarFile
            if (-not (Test-Path $resolvedVarFile)) {
                throw "Archivo tfvars no encontrado en $TfDir : $VarFile"
            }
            $tfArgs += "-var-file=$VarFile"
        }
        & terraform @tfArgs
        if ($LASTEXITCODE -ne 0) { throw "terraform $Action falló." }
    }
} finally {
    Pop-Location
}
Write-Host "[Multi-Cloud Lakehouse] Operación Terraform '$Action' finalizada correctamente."
