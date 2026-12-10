<#
.SYNOPSIS
    Elimina suscripción/topics Pub/Sub, bucket de staging Dataflow, dataset BigQuery,
    bindings IAM y Service Account de workers de 09-kafka-gcp-streaming.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$StagingBucket,
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Topic = "retail-orders-raw",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$DlqTopic = "retail-orders-dlq",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Subscription = "retail-orders-raw-sub",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')][string]$BqDataset = "streaming_retail",
    [ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$WorkerSaName = "sa-dataflow-streaming"
)

$ErrorActionPreference = "Stop"
$workerSaEmail = "${WorkerSaName}@${ProjectId}.iam.gserviceaccount.com"

gcloud pubsub subscriptions delete $Subscription --project=$ProjectId --quiet 2>$null
gcloud pubsub topics delete $Topic --project=$ProjectId --quiet 2>$null
gcloud pubsub topics delete $DlqTopic --project=$ProjectId --quiet 2>$null
bq rm -r -f -d "${ProjectId}:${BqDataset}" 2>$null
gcloud storage rm -r "gs://$StagingBucket" 2>$null

gcloud projects remove-iam-policy-binding $ProjectId `
    --member="serviceAccount:$workerSaEmail" `
    --role="roles/dataflow.worker" 2>$null | Out-Null
gcloud iam service-accounts delete $workerSaEmail --project=$ProjectId --quiet 2>$null

Write-Host "Limpieza de recursos GCP Streaming e IAM completada."
