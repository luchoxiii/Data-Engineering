<#
.SYNOPSIS
    Despliegue controlado de la Plataforma de Datos Empresarial (Proyecto 15 - Nivel Senior).
.DESCRIPTION
    Valida parámetros contra CWE-78, ejecuta auditoría de controles y lanza Terraform/Docker/CLI en modo seguro.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(dev|staging|prod)$')]
    [string]$Environment,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(validate|plan|apply)$')]
    [string]$Action = "validate",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(|CHG-[0-9]{4,10}|APR-[A-Za-z0-9_-]{4,32})$')]
    [string]$ApprovalTicket = "",

    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ($Environment -eq "prod" -and $Action -eq "apply" -and [string]::IsNullOrWhiteSpace($ApprovalTicket)) {
    throw "Bloqueado por gobernanza: Action='apply' en 'prod' requiere -ApprovalTicket (CHG-xxxx o APR-xxxx)."
}

$ProjectRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$TfDir = Join-Path $ProjectRoot "terraform"

Write-Host "[platform-15] Environment=$Environment | Action=$Action | DryRun=$DryRun"

if ($DryRun) {
    Write-Host "[DRY-RUN] 1. enterprise-platform --validate-platform --json-summary"
    Write-Host "[DRY-RUN] 2. terraform -chdir=$TfDir init -backend=false && validate"
    Write-Host "[DRY-RUN] 3. terraform -chdir=$TfDir $Action -var=environment=$Environment"
    exit 0
}

if (Get-Command enterprise-platform -ErrorAction SilentlyContinue) {
    & enterprise-platform --validate-platform --json-summary
    if ($LASTEXITCODE -ne 0) {
        throw "La validación de controles de la plataforma falló."
    }
}

if ($Action -in @("plan", "apply")) {
    if (-not (Get-Command terraform -ErrorAction SilentlyContinue)) {
        throw "Terraform CLI no encontrado en PATH."
    }
    & terraform "-chdir=$TfDir" init -input=false
    if ($LASTEXITCODE -ne 0) { throw "terraform init falló." }
    & terraform "-chdir=$TfDir" $Action -input=false "-var=environment=$Environment"
    if ($LASTEXITCODE -ne 0) { throw "terraform $Action falló." }
}
