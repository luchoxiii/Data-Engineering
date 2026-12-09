#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona bucket GCS, dataset BigQuery y Service Account de forma idempotente con privilegios mínimos.
# Uso: ./scripts/setup_gcp.sh <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]

PROJECT_ID="${1:?Uso: $0 <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]}"
BUCKET_NAME="${2:?Uso: $0 <PROJECT_ID> <BUCKET_NAME> [LOCATION] [DATASET]}"
LOCATION="${3:-US}"
DATASET="${4:-retail_datalake}"
SA_NAME="datalake-etl-sa"
SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

# Validación estricta de parámetros (OWASP A03 / CWE-78)
[[ "${PROJECT_ID}" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || { echo "PROJECT_ID inválido" >&2; exit 1; }
[[ "${BUCKET_NAME}" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]] || { echo "BUCKET_NAME inválido" >&2; exit 1; }
[[ "${LOCATION}" =~ ^[A-Za-z0-9_-]{2,30}$ ]] || { echo "LOCATION inválido" >&2; exit 1; }
[[ "${DATASET}" =~ ^[A-Za-z_][A-Za-z0-9_]{0,127}$ ]] || { echo "DATASET inválido" >&2; exit 1; }

gcloud config set project "${PROJECT_ID}"
gcloud services enable storage.googleapis.com bigquery.googleapis.com iam.googleapis.com

if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --project="${PROJECT_ID}" \
    --location="${LOCATION}" \
    --uniform-bucket-level-access \
    --public-access-prevention
fi

if ! bq show --project_id="${PROJECT_ID}" "${PROJECT_ID}:${DATASET}" >/dev/null 2>&1; then
  bq --project_id="${PROJECT_ID}" --location="${LOCATION}" mk --dataset \
    --description "Data Lake basico en GCP" \
    "${PROJECT_ID}:${DATASET}"
fi

if ! gcloud iam service-accounts describe "${SA_EMAIL}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  gcloud iam service-accounts create "${SA_NAME}" \
    --project="${PROJECT_ID}" \
    --display-name "GCP Data Lake ETL Service Account"
  sleep 10
fi

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --project="${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectAdmin"

gcloud projects add-iam-policy-binding "${PROJECT_ID}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser"

# Principio de mínimo privilegio (OWASP A01): dataEditor acotado SOLO al dataset objetivo
bq query --project_id="${PROJECT_ID}" --location="${LOCATION}" --use_legacy_sql=false \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.${DATASET}\` TO 'serviceAccount:${SA_EMAIL}'"

echo "Recursos creados correctamente."
