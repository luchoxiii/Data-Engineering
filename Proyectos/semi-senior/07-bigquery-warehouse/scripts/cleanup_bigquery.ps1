<#
.SYNOPSIS
    Elimina datasets BigQuery, bucket GCS y Service Account creados para 07-bigquery-warehouse.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "sa-bq-dbt-warehouse"
)

$ErrorActionPreference = "Stop"

foreach ($ds in @("marts_retail", "staging_retail", "raw_retail")) {
    Write-Host "==> Eliminando dataset BigQuery: ${ProjectId}:${ds}"
    bq rm -r -f -d "${ProjectId}:${ds}" 2>$null
}

Write-Host "==> Eliminando bucket Cloud Storage: gs://$BucketName"
gcloud storage rm -r "gs://$BucketName" 2>$null

$saEmail = "${ServiceAccountName}@${ProjectId}.iam.gserviceaccount.com"
Write-Host "==> Eliminando Service Account: $saEmail"
gcloud iam service-accounts delete $saEmail --quiet 2>$null

Write-Host "Limpieza de recursos GCP finalizada."
