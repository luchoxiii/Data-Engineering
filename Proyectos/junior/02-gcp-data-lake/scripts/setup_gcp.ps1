<#
.SYNOPSIS
    Aprovisiona recursos mínimos de GCP para el proyecto 02-gcp-data-lake
    de forma idempotente aplicando principio de privilegios mínimos.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[A-Za-z0-9_-]{2,30}$')][string]$Location = "US",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{0,127}$')][string]$Dataset = "retail_datalake",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "datalake-etl-sa"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

function Assert-GcpSuccess {
    param([Parameter(Mandatory = $true)][string]$StepName)
    if ($LASTEXITCODE -ne 0) {
        throw "Fallo GCP CLI en paso '$StepName' (exit=$LASTEXITCODE)."
    }
}

$SaEmail = "$ServiceAccountName@$ProjectId.iam.gserviceaccount.com"

Write-Host "==> Configurando proyecto activo: $ProjectId"
gcloud config set project $ProjectId | Out-Null; Assert-GcpSuccess "gcloud config set project"

Write-Host "==> Habilitando APIs (Cloud Storage, BigQuery e IAM)"
gcloud services enable storage.googleapis.com bigquery.googleapis.com iam.googleapis.com | Out-Null; Assert-GcpSuccess "gcloud services enable"

Write-Host "==> Verificando/creando bucket endurecido (UBLA + Public Access Prevention): gs://$BucketName ($Location)"
gcloud storage buckets describe "gs://$BucketName" --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    gcloud storage buckets create "gs://$BucketName" `
        --project=$ProjectId `
        --location=$Location `
        --uniform-bucket-level-access `
        --public-access-prevention | Out-Null; Assert-GcpSuccess "gcloud storage buckets create"
} else {
    Write-Host "    Bucket ya existe: gs://$BucketName"
}

Write-Host "==> Verificando/creando dataset de BigQuery: ${ProjectId}:${Dataset} ($Location)"
bq show --project_id=$ProjectId "${ProjectId}:${Dataset}" 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    bq --project_id=$ProjectId --location=$Location mk --dataset --description "Data Lake basico en GCP" "${ProjectId}:${Dataset}" | Out-Null; Assert-GcpSuccess "bq mk dataset"
} else {
    Write-Host "    Dataset ya existe: ${ProjectId}:${Dataset}"
}

Write-Host "==> Verificando/creando Service Account de privilegios minimos: $SaEmail"
gcloud iam service-accounts describe $SaEmail --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    gcloud iam service-accounts create $ServiceAccountName `
        --project=$ProjectId `
        --display-name "GCP Data Lake ETL Service Account" | Out-Null; Assert-GcpSuccess "gcloud iam service-accounts create"
    Write-Host "    Esperando propagacion de IAM (10s)..."
    Start-Sleep -Seconds 10
} else {
    Write-Host "    Service Account ya existe: $SaEmail"
}

Write-Host "==> Asignando permisos minimos (bucket + dataset especifico + jobUser)"
gcloud storage buckets add-iam-policy-binding "gs://$BucketName" `
    --project=$ProjectId `
    --member="serviceAccount:$SaEmail" `
    --role="roles/storage.objectAdmin" | Out-Null; Assert-GcpSuccess "bucket IAM binding"

gcloud projects add-iam-policy-binding $ProjectId `
    --member="serviceAccount:$SaEmail" `
    --role="roles/bigquery.jobUser" | Out-Null; Assert-GcpSuccess "bigquery.jobUser binding"

# Principio de minimo privilegio (OWASP A01): dataEditor acotado SOLO al dataset objetivo
# Nota PowerShell: doble backtick (``) emite un backtick literal sin corromper el SQL ni escapar 'r'/'$'
$GrantSql = "GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``${ProjectId}.${Dataset}`` TO 'serviceAccount:${SaEmail}'"
bq query --project_id=$ProjectId --location=$Location --use_legacy_sql=false $GrantSql | Out-Null; Assert-GcpSuccess "bq GRANT dataEditor ON SCHEMA"

Write-Host "Listo. Configura STORAGE_MODE=gcs, GCP_PROJECT_ID=$ProjectId, GCP_LOCATION=$Location y GCS_BUCKET_NAME=$BucketName en .env."
