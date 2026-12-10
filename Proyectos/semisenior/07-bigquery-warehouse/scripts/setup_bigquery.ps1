<#
.SYNOPSIS
    Aprovisiona bucket GCS privado, datasets BigQuery gobernados (raw/staging/marts)
    y Service Account con privilegios mínimos para 07-bigquery-warehouse (OWASP A01/A03).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$BucketName,
    [ValidatePattern('^[A-Za-z0-9_-]{2,32}$')][string]$Location = "US",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ServiceAccountName = "sa-bq-dbt-warehouse",
    [ValidateRange(1, 3650)][int]$RawRetentionDays = 90
)

$ErrorActionPreference = "Stop"

function Invoke-Checked {
    param([scriptblock]$Cmd, [string]$StepName)
    & $Cmd
    if ($LASTEXITCODE -ne 0) {
        throw "Falló el paso '$StepName' (exit code $LASTEXITCODE)."
    }
}

Write-Host "==> Configurando proyecto GCP y habilitando APIs requeridas: $ProjectId"
Invoke-Checked { gcloud config set project $ProjectId | Out-Null } "gcloud config set project"
Invoke-Checked {
    gcloud services enable bigquery.googleapis.com storage.googleapis.com bigquerydatapolicy.googleapis.com --project=$ProjectId | Out-Null
} "gcloud services enable"

Write-Host "==> Verificando/creando bucket Cloud Storage privado (PAP + UBLA): gs://$BucketName"
gcloud storage buckets describe "gs://$BucketName" --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        gcloud storage buckets create "gs://$BucketName" `
            --project=$ProjectId `
            --location=$Location `
            --uniform-bucket-level-access `
            --public-access-prevention | Out-Null
    } "gcloud storage buckets create"
} else {
    Write-Host "    Bucket gs://$BucketName ya existe (idempotente)."
}

$rawExpirationSec = $RawRetentionDays * 86400
$datasets = @(
    @{ Name = "raw_retail"; Classification = "restricted_pii"; ExpSec = $rawExpirationSec },
    @{ Name = "staging_retail"; Classification = "confidential_pseudonymized"; ExpSec = 0 },
    @{ Name = "marts_retail"; Classification = "internal_analytics"; ExpSec = 0 }
)

foreach ($ds in $datasets) {
    $dsId = "${ProjectId}:$($ds.Name)"
    Write-Host "==> Verificando/creando dataset BigQuery gobernado: $dsId (location=$Location)"
    bq show --project_id=$ProjectId $dsId 2>$null | Out-Null
    if ($LASTEXITCODE -ne 0) {
        $mkArgs = @(
            "mk", "--dataset",
            "--location=$Location",
            "--label=owner:data-platform-team",
            "--label=domain:retail",
            "--label=classification:$($ds.Classification)"
        )
        if ($ds.ExpSec -gt 0) {
            $mkArgs += "--default_table_expiration=$($ds.ExpSec)"
        }
        $mkArgs += $dsId
        Invoke-Checked { & bq @mkArgs | Out-Null } "bq mk $dsId"
    } else {
        Write-Host "    Dataset $dsId ya existe (idempotente)."
    }
}

$saEmail = "${ServiceAccountName}@${ProjectId}.iam.gserviceaccount.com"
Write-Host "==> Verificando/creando Service Account de mínimo privilegio: $saEmail"
gcloud iam service-accounts describe $saEmail --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        gcloud iam service-accounts create $ServiceAccountName `
            --project=$ProjectId `
            --display-name="dbt BigQuery Warehouse Service Account" | Out-Null
    } "gcloud iam service-accounts create"
    Write-Host "    Esperando propagación IAM (10s)..."
    Start-Sleep -Seconds 10
}

Invoke-Checked {
    gcloud projects add-iam-policy-binding $ProjectId `
        --member="serviceAccount:$saEmail" `
        --role="roles/bigquery.jobUser" `
        --condition=None | Out-Null
} "IAM bigquery.jobUser"

Invoke-Checked {
    gcloud storage buckets add-iam-policy-binding "gs://$BucketName" `
        --member="serviceAccount:$saEmail" `
        --role="roles/storage.objectViewer" | Out-Null
} "IAM storage.objectViewer"

Write-Host "==> Aplicando permisos acotados por dataset (location=$Location, raw=Viewer, staging/marts=Editor)"
# Ejecutar cada GRANT por separado como argumento directo evita truncado de stdin en Windows bq.cmd
$grants = @(
    "GRANT ``roles/bigquery.dataViewer`` ON SCHEMA ``$ProjectId.raw_retail`` TO 'serviceAccount:$saEmail';",
    "GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``$ProjectId.staging_retail`` TO 'serviceAccount:$saEmail';",
    "GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``$ProjectId.marts_retail`` TO 'serviceAccount:$saEmail';"
)
foreach ($stmt in $grants) {
    Invoke-Checked {
        bq query --nouse_legacy_sql --project_id=$ProjectId --location=$Location $stmt | Out-Null
    } "BigQuery dataset GRANT"
}

Write-Host "Recursos GCP/BigQuery aprovisionados y gobernados correctamente."
