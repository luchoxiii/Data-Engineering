<#
.SYNOPSIS
    Aprovisiona bucket GCS, datasets BigQuery (raw/staging/marts) y Service Account
    con privilegios mínimos para 07-bigquery-warehouse (OWASP A01/A03).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[A-Za-z0-9_-]{2,20}$')][string]$Location = "US",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "sa-bq-dbt-warehouse"
)

$ErrorActionPreference = "Stop"

Write-Host "==> Configurando proyecto GCP: $ProjectId"
gcloud config set project $ProjectId | Out-Null

Write-Host "==> Creando bucket Cloud Storage privado (PAP + UBLA): gs://$BucketName"
gcloud storage buckets create "gs://$BucketName" `
    --location=$Location `
    --uniform-bucket-level-access `
    --public-access-prevention | Out-Null

foreach ($ds in @("raw_retail", "staging_retail", "marts_retail")) {
    Write-Host "==> Creando dataset BigQuery: ${ProjectId}:${ds}"
    bq mk --dataset --location=$Location "${ProjectId}:${ds}" 2>$null
}

$saEmail = "${ServiceAccountName}@${ProjectId}.iam.gserviceaccount.com"
Write-Host "==> Creando Service Account de mínimo privilegio: $saEmail"
gcloud iam service-accounts create $ServiceAccountName `
    --display-name="dbt BigQuery Warehouse Service Account" 2>$null

gcloud projects add-iam-policy-binding $ProjectId `
    --member="serviceAccount:$saEmail" `
    --role="roles/bigquery.jobUser" | Out-Null

gcloud storage buckets add-iam-policy-binding "gs://$BucketName" `
    --member="serviceAccount:$saEmail" `
    --role="roles/storage.objectViewer" | Out-Null

Write-Host "==> Aplicando permisos acotados por dataset (raw=Viewer, staging/marts=Editor)"
$sqlGrant = @"
GRANT ``roles/bigquery.dataViewer`` ON SCHEMA ``$ProjectId.raw_retail`` TO 'serviceAccount:$saEmail';
GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``$ProjectId.staging_retail`` TO 'serviceAccount:$saEmail';
GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``$ProjectId.marts_retail`` TO 'serviceAccount:$saEmail';
"@
$sqlGrant | bq query --use_legacy_sql=false --project_id=$ProjectId | Out-Null

Write-Host "Recursos GCP/BigQuery aprovisionados correctamente."
