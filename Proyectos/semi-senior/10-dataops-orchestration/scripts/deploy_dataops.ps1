<#
.SYNOPSIS
    Despliega DAGs y modelos dbt hacia Cloud Composer (GCP) o levanta el stack local Docker/Podman Compose.
.DESCRIPTION
    Aplica validación estricta por allowlist en todos los parámetros para prevenir Command Injection (CWE-78).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(local-compose|gcp-composer)$')]
    [string]$Target,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z][a-z0-9-]{2,62}$')]
    [string]$ComposerBucket = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^(docker|podman)$')]
    [string]$ContainerCli = "podman"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$ProjectRoot = Split-Path -Parent $PSScriptRoot

if ($Target -eq "local-compose") {
    $EnvPath = Join-Path $ProjectRoot ".env"
    if (-not (Test-Path $EnvPath)) {
        throw "Falta archivo .env en $ProjectRoot. Copiá .env.example y definí contraseñas fuertes."
    }
    Write-Host "[DataOps] Validando artefactos antes de levantar Compose..."
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") config | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "Validación de compose.yaml falló." }
    & $ContainerCli compose -f (Join-Path $ProjectRoot "compose.yaml") up -d
    if ($LASTEXITCODE -ne 0) { throw "No se pudo levantar el stack Compose." }
    Write-Host "[DataOps] Stack Airflow + PostgreSQL activo en http://127.0.0.1:8080"
    exit 0
}

if ([string]::IsNullOrWhiteSpace($ComposerBucket)) {
    throw "Para Target='gcp-composer' debés especificar -ComposerBucket (ej. us-central1-composer-dags)."
}

Write-Host "[DataOps] Sincronizando DAGs y proyecto dbt hacia gs://$ComposerBucket ..."
& gcloud storage cp (Join-Path $ProjectRoot "dags\*.py") "gs://$ComposerBucket/dags/"
if ($LASTEXITCODE -ne 0) { throw "Falló la carga de DAGs a GCS." }
& gcloud storage cp --recursive (Join-Path $ProjectRoot "dbt") "gs://$ComposerBucket/data/dbt/"
if ($LASTEXITCODE -ne 0) { throw "Falló la carga de modelos dbt a GCS." }
Write-Host "[DataOps] Despliegue en Cloud Composer finalizado correctamente."
