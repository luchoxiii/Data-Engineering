<#
.SYNOPSIS
    Elimina datasets BigQuery, bucket GCS, bindings IAM huérfanos y Service Account
    creados para 07-bigquery-warehouse.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "sa-bq-dbt-warehouse"
)

$ErrorActionPreference = "Stop"
$saEmail = "${ServiceAccountName}@${ProjectId}.iam.gserviceaccount.com"

foreach ($ds in @("marts_retail", "staging_retail", "raw_retail")) {
    Write-Host "==> Eliminando dataset BigQuery: ${ProjectId}:${ds}"
    bq rm -r -f -d "${ProjectId}:${ds}" 2>$null
}

Write-Host "==> Revocando bindings IAM en proyecto antes de eliminar Service Account (higiene IAM)"
gcloud projects remove-iam-policy-binding $ProjectId `
    --member="serviceAccount:$saEmail" `
    --role="roles/bigquery.jobUser" 2>$null | Out-Null

Write-Host "==> Eliminando bucket Cloud Storage: gs://$BucketName"
gcloud storage rm -r "gs://$BucketName" 2>$null

Write-Host "==> Eliminando Service Account: $saEmail"
gcloud iam service-accounts delete $saEmail --project=$ProjectId --quiet 2>$null

Write-Host "Limpieza de recursos GCP e IAM finalizada."
