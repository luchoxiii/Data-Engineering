<#
.SYNOPSIS
    Elimina los recursos de GCP creados para el proyecto 02-gcp-data-lake
    para evitar costos residuales.
#>
param(
    [Parameter(Mandatory = $true)][string]$ProjectId,
    [Parameter(Mandatory = $true)][string]$BucketName,
    [string]$Dataset = "retail_datalake",
    [string]$ServiceAccountName = "datalake-etl-sa"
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
