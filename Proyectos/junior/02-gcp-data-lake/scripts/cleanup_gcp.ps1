<#
.SYNOPSIS
    Elimina los recursos de GCP creados para el proyecto 02-gcp-data-lake
    para evitar costos residuales.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{0,127}$')][string]$Dataset = "retail_datalake",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "datalake-etl-sa"
)

$ErrorActionPreference = "Stop"
$SaEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

Write-Warning "Se eliminaran el dataset '$Dataset', el bucket 'gs://$BucketName' y la SA '$SaEmail'."
$confirm = Read-Host "Escribi 'ELIMINAR' para confirmar"
if ($confirm -ne "ELIMINAR") {
    Write-Host "Operacion cancelada."
    exit 0
}

bq rm -r -f -d "${ProjectId}:${Dataset}"
gcloud storage rm -r "gs://$BucketName"
gcloud iam service-accounts delete $SaEmail --quiet

Write-Host "Recursos eliminados correctamente."
