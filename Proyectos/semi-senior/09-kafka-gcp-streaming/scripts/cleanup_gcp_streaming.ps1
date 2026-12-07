<#
.SYNOPSIS
    Elimina suscripción/topics Pub/Sub, bucket de staging Dataflow y dataset BigQuery de 09-kafka-gcp-streaming.
#>
param(
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z][a-z0-9-]{4,28}[a-z0-9]$')][string]$ProjectId,
    [Parameter(Mandatory = $true)][ValidatePattern('^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$')][string]$StagingBucket,
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Topic = "retail-orders-raw",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$DlqTopic = "retail-orders-dlq",
    [ValidatePattern('^[A-Za-z0-9._-]{3,128}$')][string]$Subscription = "retail-orders-raw-sub",
    [ValidatePattern('^[A-Za-z_][A-Za-z0-9_]{1,62}$')][string]$BqDataset = "streaming_retail"
)

$ErrorActionPreference = "Stop"

gcloud pubsub subscriptions delete $Subscription --project=$ProjectId --quiet 2>$null
gcloud pubsub topics delete $Topic --project=$ProjectId --quiet 2>$null
gcloud pubsub topics delete $DlqTopic --project=$ProjectId --quiet 2>$null
bq rm -r -f -d "${ProjectId}:${BqDataset}" 2>$null
gcloud storage rm -r "gs://$StagingBucket" 2>$null

Write-Host "Limpieza de recursos GCP Streaming completada."
