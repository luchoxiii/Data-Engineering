<#
.SYNOPSIS
    Construye y ejecuta el contenedor OCI rootless de clasificación NLP de tickets (Podman o Docker).
.DESCRIPTION
    Valida estrictamente todos los parámetros mediante [ValidatePattern] / [ValidateRange] (CWE-78).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(build|validate|run-triage)$')]
    [string]$Target,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(docker|podman)$')]
    [string]$ContainerCli = "podman",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z0-9][a-z0-9._:/-]{1,64}$')]
    [string]$ImageTag = "nlp-ticket-triage:latest",

    [Parameter(Mandatory = $false)]
    [ValidateRange(100, 50000)]
    [int]$TrainSize = 600,

    [Parameter(Mandatory = $false)]
    [ValidateRange(20, 20000)]
    [int]$InferSize = 150
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Target -eq "build") {
    Write-Host "[NLP Ticket Triage] Construyendo imagen OCI rootless ($ImageTag) con $ContainerCli..."
    & $ContainerCli build -f (Join-Path $ProjectRoot "Containerfile") -t $ImageTag $ProjectRoot
    if ($LASTEXITCODE -ne 0) { throw "Error construyendo la imagen $ImageTag." }
    exit 0
}

if ($Target -eq "validate") {
    Write-Host "[NLP Ticket Triage] Ejecutando auditoría estática dentro del contenedor..."
    & $ContainerCli run --rm $ImageTag --validate-nlp --json-summary
    if ($LASTEXITCODE -ne 0) { throw "Falló la validación dentro del contenedor." }
    exit 0
}

Write-Host "[NLP Ticket Triage] Ejecutando entrenamiento y triage gobernado ($TrainSize train / $InferSize infer)..."
& $ContainerCli run --rm $ImageTag --train-size $TrainSize --infer-size $InferSize --json-summary
if ($LASTEXITCODE -ne 0) { throw "Error ejecutando triage en contenedor." }
