#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona bucket GCS, dataset BigQuery y Service Account con privilegios mínimos.
# Uso: ./scripts/setup_gcp.sh <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]

PROJECT_ID="${1:?Uso: $0 <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]}"
BUCKET_NAME="${2:?Uso: $0 <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]}"
LOCATION="${3:-US}"
DATASET="${4:-retail_datalake}"
SA_NAME="datalake-etl-sa"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud config set project "${PROJECT_ID}"
gcloud services enable storage.googleapis.com bigquery.googleapis.com

gcloud storage buckets create "gs://${BUCKET_NAME}" \
  --location="${LOCATION}" \
  --uniform-bucket-level-access \
  --public-access-prevention

bq --location="${LOCATION}" mk --dataset \
  --description "Data Lake basico en GCP" \
  "${PROJECT_ID}:${DATASET}"

gcloud iam service-accounts create "${SA_NAME}" \
  --display-name "GCP Data Lake ETL Service Account"

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectAdmin"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser"

# Principio de mínimo privilegio (OWASP A01): dataEditor acotado SOLO al dataset objetivo
bq query --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.${DATASET}\` TO 'serviceAccount:${SA_EMAIL}'"

echo "Recursos creados correctamente."
