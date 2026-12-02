<#
.SYNOPSIS
    Aprovisiona recursos mínimos de GCP para el proyecto 02-gcp-data-lake
    aplicando principio de privilegios mínimos.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[A-Za-z0-9_-]{2,30}$')][string]$Location = "US",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{0,127}$')][string]$Dataset = "retail_datalake",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "datalake-etl-sa"
)

$ErrorActionPreference = "Stop"
$SaEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

Write-Host "==> Configurando proyecto activo: $ProjectId"
gcloud config set project $ProjectId

Write-Host "==> Habilitando APIs (Cloud Storage y BigQuery)"
gcloud services enable storage.googleapis.com bigquery.googleapis.com

Write-Host "==> Creando bucket con Uniform Bucket-Level Access y Public Access Prevention: gs://$BucketName"
gcloud storage buckets create "gs://$BucketName" `
    --location=$Location `
    --uniform-bucket-level-access `
    --public-access-prevention

Write-Host "==> Creando dataset de BigQuery: $Dataset"
bq --location=$Location mk --dataset --description "Data Lake basico en GCP" "${ProjectId}:${Dataset}"

Write-Host "==> Creando Service Account de privilegios minimos: $SaEmail"
gcloud iam service-accounts create $ServiceAccountName `
    --display-name "GCP Data Lake ETL Service Account"

Write-Host "==> Asignando permisos minimos (bucket + dataset especifico + jobUser)"
gcloud storage buckets add-iam-policy-binding "gs://$BucketName" `
    --member="serviceAccount:$SaEmail" `
    --role="roles/storage.objectAdmin"

gcloud projects add-iam-policy-binding $ProjectId `
    --member="serviceAccount:$SaEmail" `
    --role="roles/bigquery.jobUser"

# Principio de minimo privilegio (OWASP A01): dataEditor acotado SOLO al dataset objetivo
bq query --use_legacy_sql=false "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${ProjectId}.${Dataset}\` TO 'serviceAccount:${SaEmail}'"

Write-Host "Listo. Configura STORAGE_MODE=gcs en .env y autenticate con ADC o la SA."
