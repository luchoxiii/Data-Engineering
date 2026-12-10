<#
.SYNOPSIS
    Despliega DAGs, paquete Python y modelos dbt hacia Cloud Composer (GCP), AWS MWAA (S3)
    o levanta el stack local Docker/Podman Compose.
.DESCRIPTION
    Aplica validación estricta por allowlist en todos los parámetros para prevenir Command Injection (CWE-78).
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern('^(local-compose|gcp-composer|aws-mwaa)$')]
    [string]$Target,

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')]
    [string]$ComposerBucket = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^$|^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$')]
    [string]$MwaaBucket = "",

    [Parameter(Mandatory = $false)]
    [ValidatePattern('^[a-z]{2}(-[a-z]+)+-\d$')]
    [string]$AwsRegion = "us-east-1",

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

if ($Target -eq "gcp-composer") {
    if ([string]::IsNullOrWhiteSpace($ComposerBucket)) {
        throw "Para Target='gcp-composer' debés especificar -ComposerBucket (ej. us-central1-composer-dags)."
    }
    Write-Host "[DataOps] Sincronizando DAGs, paquete Python y proyecto dbt hacia gs://$ComposerBucket ..."
    & gcloud storage cp (Join-Path $ProjectRoot "dags\*.py") "gs://$ComposerBucket/dags/"
    if ($LASTEXITCODE -ne 0) { throw "Falló la carga de DAGs a GCS." }
    & gcloud storage cp --recursive (Join-Path $ProjectRoot "src\dataops_orchestration") "gs://$ComposerBucket/dags/"
    if ($LASTEXITCODE -ne 0) { throw "Falló la carga del paquete Python a GCS." }
    & gcloud storage cp --recursive (Join-Path $ProjectRoot "dbt") "gs://$ComposerBucket/data/"
    if ($LASTEXITCODE -ne 0) { throw "Falló la carga de modelos dbt a gs://$ComposerBucket/data/dbt." }
    Write-Host "[DataOps] Despliegue en GCP Cloud Composer finalizado correctamente."
    exit 0
}

if ([string]::IsNullOrWhiteSpace($MwaaBucket)) {
    throw "Para Target='aws-mwaa' debés especificar -MwaaBucket (bucket S3 del entorno MWAA)."
}
Write-Host "[DataOps] Sincronizando DAGs, paquete Python y dbt cifrados (SSE AES256) hacia s3://$MwaaBucket ..."
& aws s3 sync (Join-Path $ProjectRoot "dags") "s3://$MwaaBucket/dags/" --region $AwsRegion --sse AES256 --exclude "dataops_orchestration/*" --exclude "dbt/*" --delete
if ($LASTEXITCODE -ne 0) { throw "Falló la carga de DAGs a AWS S3 MWAA." }
& aws s3 sync (Join-Path $ProjectRoot "src\dataops_orchestration") "s3://$MwaaBucket/dags/dataops_orchestration/" --region $AwsRegion --sse AES256 --delete
if ($LASTEXITCODE -ne 0) { throw "Falló la carga del paquete Python a AWS S3 MWAA." }
& aws s3 sync (Join-Path $ProjectRoot "dbt") "s3://$MwaaBucket/dags/dbt/" --region $AwsRegion --sse AES256 --delete
if ($LASTEXITCODE -ne 0) { throw "Falló la carga de modelos dbt a AWS S3 MWAA." }
Write-Host "[DataOps] Despliegue en AWS MWAA finalizado correctamente."
