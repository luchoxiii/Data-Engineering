#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona Pub/Sub (+ DLQ), GCS privado para Dataflow y BigQuery (OWASP A01/A03).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <GCP_PROJECT_ID> <GCS_STAGING_BUCKET> [GCP_REGION]" >&2
  exit 1
fi

PROJECT_ID="$1"
STAGING_BUCKET="$2"
REGION="${3:-us-central1}"
TOPIC="retail-orders-raw"
DLQ_TOPIC="retail-orders-dlq"
SUBSCRIPTION="retail-orders-raw-sub"
BQ_DATASET="streaming_retail"

if [[ ! "$PROJECT_ID" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "GCP_PROJECT_ID inválido: $PROJECT_ID" >&2
  exit 1
fi
if [[ ! "$STAGING_BUCKET" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]]; then
  echo "GCS_STAGING_BUCKET inválido: $STAGING_BUCKET" >&2
  exit 1
fi
if [[ ! "$REGION" =~ ^[a-z]+-[a-z]+[0-9]$ ]]; then
  echo "GCP_REGION inválido: $REGION" >&2
  exit 1
fi

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud storage buckets create "gs://${STAGING_BUCKET}" \
  --location="$REGION" \
  --uniform-bucket-level-access \
  --public-access-prevention >/dev/null

gcloud pubsub topics create "$TOPIC" || true
gcloud pubsub topics create "$DLQ_TOPIC" || true
gcloud pubsub subscriptions create "$SUBSCRIPTION" \
  --topic="$TOPIC" \
  --ack-deadline=60 \
  --dead-letter-topic="$DLQ_TOPIC" \
  --max-delivery-attempts=5 || true

bq mk --dataset --location=US "${PROJECT_ID}:${BQ_DATASET}" || true
echo "Recursos GCP Streaming aprovisionados correctamente."
