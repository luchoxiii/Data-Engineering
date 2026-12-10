<#
.SYNOPSIS
    Aprovisiona Pub/Sub (topic principal + DLQ + subscription + IAM de Pub/Sub Service Agent),
    bucket GCS privado para Dataflow, Service Account de mínimo privilegio para workers Dataflow
    y dataset BigQuery gobernado para 09-kafka-gcp-streaming (OWASP A01/A03).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$StagingBucket,
    [ValidatePattern('^[a-z]+-[a-z]+\d{1,2}$')][string]$Region = "us-central1",
    [ValidatePattern('^[A-Za-z0-9_-]{2,24}$')][string]$BqLocation = "US",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Topic = "retail-orders-raw",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$DlqTopic = "retail-orders-dlq",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Subscription = "retail-orders-raw-sub",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')][string]$BqDataset = "streaming_retail",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$WorkerSaName = "sa-dataflow-streaming"
)

$ErrorActionPreference = "Stop"

function Invoke-Checked {
    param([scriptblock]$Cmd, [string]$StepName)
    & $Cmd
    if ($LASTEXITCODE -ne 0) {
        throw "Falló '$StepName' (exit code $LASTEXITCODE)."
    }
}

Write-Host "==> Configurando proyecto GCP y habilitando APIs de Streaming: $ProjectId"
Invoke-Checked { gcloud config set project $ProjectId | Out-Null } "gcloud config set project"
Invoke-Checked {
    gcloud services enable pubsub.googleapis.com dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com --project=$ProjectId | Out-Null
} "gcloud services enable"

$projectNumber = (gcloud projects describe $ProjectId --format="value(projectNumber)").Trim()
if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($projectNumber)) {
    throw "No se pudo resolver projectNumber para $ProjectId."
}
$pubsubAgent = "service-${projectNumber}@gcp-sa-pubsub.iam.gserviceaccount.com"

Write-Host "==> Verificando/creando bucket privado de staging Dataflow: gs://$StagingBucket ($Region)"
gcloud storage buckets describe "gs://$StagingBucket" --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        gcloud storage buckets create "gs://$StagingBucket" `
            --project=$ProjectId `
            --location=$Region `
            --uniform-bucket-level-access `
            --public-access-prevention | Out-Null
    } "gcloud storage buckets create"
}

Write-Host "==> Verificando/creando topics Pub/Sub ($Topic, $DlqTopic) y suscripción con DLQ"
gcloud pubsub topics describe $Topic --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked { gcloud pubsub topics create $Topic --project=$ProjectId | Out-Null } "pubsub topic create $Topic"
}
gcloud pubsub topics describe $DlqTopic --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked { gcloud pubsub topics create $DlqTopic --project=$ProjectId | Out-Null } "pubsub topic create $DlqTopic"
}
gcloud pubsub subscriptions describe $Subscription --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        gcloud pubsub subscriptions create $Subscription `
            --project=$ProjectId `
            --topic=$Topic `
            --ack-deadline=60 `
            --dead-letter-topic=$DlqTopic `
            --max-delivery-attempts=5 | Out-Null
    } "pubsub subscription create $Subscription"
}

Write-Host "==> Otorgando IAM requerido al Service Agent de Pub/Sub para forwarding real hacia DLQ ($pubsubAgent)"
Invoke-Checked {
    gcloud pubsub topics add-iam-policy-binding $DlqTopic `
        --project=$ProjectId `
        --member="serviceAccount:$pubsubAgent" `
        --role="roles/pubsub.publisher" | Out-Null
} "PubSub Service Agent DLQ publisher"
Invoke-Checked {
    gcloud pubsub subscriptions add-iam-policy-binding $Subscription `
        --project=$ProjectId `
        --member="serviceAccount:$pubsubAgent" `
        --role="roles/pubsub.subscriber" | Out-Null
} "PubSub Service Agent subscription subscriber"

Write-Host "==> Verificando/creando dataset BigQuery gobernado: ${ProjectId}:${BqDataset} (location=$BqLocation)"
bq show --project_id=$ProjectId "${ProjectId}:${BqDataset}" 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        bq mk --dataset --location=$BqLocation `
            --label=owner:data-platform-team `
            --label=domain:retail `
            --label=classification:confidential_streaming `
            "${ProjectId}:${BqDataset}" | Out-Null
    } "bq mk dataset"
}

$workerSaEmail = "${WorkerSaName}@${ProjectId}.iam.gserviceaccount.com"
Write-Host "==> Verificando/creando Service Account de mínimo privilegio para Dataflow workers: $workerSaEmail"
gcloud iam service-accounts describe $workerSaEmail --project=$ProjectId 2>$null | Out-Null
if ($LASTEXITCODE -ne 0) {
    Invoke-Checked {
        gcloud iam service-accounts create $WorkerSaName `
            --project=$ProjectId `
            --display-name="Dataflow Streaming Worker Least-Privilege SA" | Out-Null
    } "create Dataflow worker SA"
    Start-Sleep -Seconds 10
}

Invoke-Checked {
    gcloud projects add-iam-policy-binding $ProjectId `
        --member="serviceAccount:$workerSaEmail" `
        --role="roles/dataflow.worker" `
        --condition=None | Out-Null
} "IAM dataflow.worker"
Invoke-Checked {
    gcloud pubsub subscriptions add-iam-policy-binding $Subscription `
        --project=$ProjectId `
        --member="serviceAccount:$workerSaEmail" `
        --role="roles/pubsub.subscriber" | Out-Null
} "IAM worker pubsub.subscriber"
Invoke-Checked {
    gcloud pubsub topics add-iam-policy-binding $DlqTopic `
        --project=$ProjectId `
        --member="serviceAccount:$workerSaEmail" `
        --role="roles/pubsub.publisher" | Out-Null
} "IAM worker dlq pubsub.publisher"
Invoke-Checked {
    gcloud storage buckets add-iam-policy-binding "gs://$StagingBucket" `
        --member="serviceAccount:$workerSaEmail" `
        --role="roles/storage.objectAdmin" | Out-Null
} "IAM worker staging storage.objectAdmin"

$sqlGrant = @"
GRANT ``roles/bigquery.dataEditor`` ON SCHEMA ``$ProjectId.$BqDataset`` TO 'serviceAccount:$workerSaEmail';
"@
Invoke-Checked {
    $sqlGrant | bq query --use_legacy_sql=false --project_id=$ProjectId --location=$BqLocation | Out-Null
} "BigQuery worker dataset GRANT"

Write-Host "Recursos GCP Streaming (Pub/Sub + DLQ IAM + Dataflow SA + BigQuery) aprovisionados correctamente."
