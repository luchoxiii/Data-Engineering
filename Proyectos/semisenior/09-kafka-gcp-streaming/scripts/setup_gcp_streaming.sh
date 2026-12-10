#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona Pub/Sub (+ DLQ + IAM del Service Agent), GCS privado, SA Dataflow mínimo privilegio y BigQuery (OWASP A01/A03).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <GCP_PROJECT_ID> <GCS_STAGING_BUCKET> [GCP_REGION] [BQ_LOCATION]" >&2
  exit 1
fi

PROJECT_ID="$1"
STAGING_BUCKET="$2"
REGION="${3:-us-central1}"
BQ_LOCATION="${4:-US}"
TOPIC="retail-orders-raw"
DLQ_TOPIC="retail-orders-dlq"
SUBSCRIPTION="retail-orders-raw-sub"
BQ_DATASET="streaming_retail"
WORKER_SA_NAME="sa-dataflow-streaming"

if [[ ! "$PROJECT_ID" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "GCP_PROJECT_ID inválido: $PROJECT_ID" >&2
  exit 1
fi
if [[ ! "$STAGING_BUCKET" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]]; then
  echo "GCS_STAGING_BUCKET inválido: $STAGING_BUCKET" >&2
  exit 1
fi
if [[ ! "$REGION" =~ ^[a-z]+-[a-z]+[0-9]{1,2}$ ]]; then
  echo "GCP_REGION inválido: $REGION" >&2
  exit 1
fi
if [[ ! "$BQ_LOCATION" =~ ^[A-Za-z0-9_-]{2,24}$ ]]; then
  echo "BQ_LOCATION inválido: $BQ_LOCATION" >&2
  exit 1
fi

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable pubsub.googleapis.com dataflow.googleapis.com bigquery.googleapis.com storage.googleapis.com \
  --project="$PROJECT_ID" >/dev/null

PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
PUBSUB_AGENT="service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"

if ! gcloud storage buckets describe "gs://${STAGING_BUCKET}" --project="$PROJECT_ID" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${STAGING_BUCKET}" \
    --project="$PROJECT_ID" \
    --location="$REGION" \
    --uniform-bucket-level-access \
    --public-access-prevention >/dev/null
fi

gcloud pubsub topics describe "$TOPIC" --project="$PROJECT_ID" >/dev/null 2>&1 || \
  gcloud pubsub topics create "$TOPIC" --project="$PROJECT_ID" >/dev/null
gcloud pubsub topics describe "$DLQ_TOPIC" --project="$PROJECT_ID" >/dev/null 2>&1 || \
  gcloud pubsub topics create "$DLQ_TOPIC" --project="$PROJECT_ID" >/dev/null
gcloud pubsub subscriptions describe "$SUBSCRIPTION" --project="$PROJECT_ID" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$SUBSCRIPTION" \
    --project="$PROJECT_ID" \
    --topic="$TOPIC" \
    --ack-deadline=60 \
    --dead-letter-topic="$DLQ_TOPIC" \
    --max-delivery-attempts=5 >/dev/null

# IAM obligatorio del Pub/Sub Service Agent para entrega real hacia DLQ
gcloud pubsub topics add-iam-policy-binding "$DLQ_TOPIC" \
  --project="$PROJECT_ID" \
  --member="serviceAccount:${PUBSUB_AGENT}" \
  --role="roles/pubsub.publisher" >/dev/null
gcloud pubsub subscriptions add-iam-policy-binding "$SUBSCRIPTION" \
  --project="$PROJECT_ID" \
  --member="serviceAccount:${PUBSUB_AGENT}" \
  --role="roles/pubsub.subscriber" >/dev/null

if ! bq show --project_id="$PROJECT_ID" "${PROJECT_ID}:${BQ_DATASET}" >/dev/null 2>&1; then
  bq mk --dataset --location="$BQ_LOCATION" \
    --label=owner:data-platform-team --label=domain:retail --label=classification:confidential_streaming \
    "${PROJECT_ID}:${BQ_DATASET}" >/dev/null
fi

WORKER_SA_EMAIL="${WORKER_SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
if ! gcloud iam service-accounts describe "$WORKER_SA_EMAIL" --project="$PROJECT_ID" >/dev/null 2>&1; then
  gcloud iam service-accounts create "$WORKER_SA_NAME" \
    --project="$PROJECT_ID" \
    --display-name="Dataflow Streaming Worker Least-Privilege SA" >/dev/null
  sleep 10
fi

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${WORKER_SA_EMAIL}" \
  --role="roles/dataflow.worker" \
  --condition=None >/dev/null
gcloud pubsub subscriptions add-iam-policy-binding "$SUBSCRIPTION" \
  --project="$PROJECT_ID" \
  --member="serviceAccount:${WORKER_SA_EMAIL}" \
  --role="roles/pubsub.subscriber" >/dev/null
gcloud pubsub topics add-iam-policy-binding "$DLQ_TOPIC" \
  --project="$PROJECT_ID" \
  --member="serviceAccount:${WORKER_SA_EMAIL}" \
  --role="roles/pubsub.publisher" >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://${STAGING_BUCKET}" \
  --member="serviceAccount:${WORKER_SA_EMAIL}" \
  --role="roles/storage.objectAdmin" >/dev/null

bq query --use_legacy_sql=false --project_id="$PROJECT_ID" --location="$BQ_LOCATION" <<EOF
GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.${BQ_DATASET}\` TO 'serviceAccount:${WORKER_SA_EMAIL}';
EOF

echo "Recursos GCP Streaming aprovisionados y gobernados correctamente."
