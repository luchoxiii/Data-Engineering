<#
.SYNOPSIS
    Aprovisiona Pub/Sub (topic principal + DLQ + subscription), bucket GCS privado para Dataflow
    y dataset BigQuery con privilegios mínimos para 09-kafka-gcp-streaming (OWASP A01/A03).
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$StagingBucket,
    [ValidatePattern('^[a-z]+-[a-z]+\d$')][string]$Region = "us-central1",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Topic = "retail-orders-raw",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$DlqTopic = "retail-orders-dlq",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Subscription = "retail-orders-raw-sub",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')][string]$BqDataset = "streaming_retail"
)

$ErrorActionPreference = "Stop"

Write-Host "==> Configurando proyecto GCP: $ProjectId"
gcloud config set project $ProjectId | Out-Null

Write-Host "==> Creando bucket privado de staging Dataflow: gs://$StagingBucket"
gcloud storage buckets create "gs://$StagingBucket" `
    --location=$Region `
    --uniform-bucket-level-access `
    --public-access-prevention | Out-Null

Write-Host "==> Creando topics Pub/Sub ($Topic, $DlqTopic) y suscripción con DLQ"
gcloud pubsub topics create $Topic 2>$null
gcloud pubsub topics create $DlqTopic 2>$null
gcloud pubsub subscriptions create $Subscription `
    --topic=$Topic `
    --ack-deadline=60 `
    --dead-letter-topic=$DlqTopic `
    --max-delivery-attempts=5 2>$null

Write-Host "==> Creando dataset BigQuery: ${ProjectId}:${BqDataset}"
bq mk --dataset --location=US "${ProjectId}:${BqDataset}" 2>$null

Write-Host "Recursos GCP Streaming (Pub/Sub + GCS Dataflow + BigQuery) aprovisionados."
