#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona GCS privado + datasets BigQuery gobernados + Service Account con mínimo privilegio (OWASP A01/A03).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <GCP_PROJECT_ID> <GCS_BUCKET_NAME> [LOCATION] [RAW_RETENTION_DAYS]" >&2
  exit 1
fi

PROJECT_ID="$1"
BUCKET_NAME="$2"
LOCATION="${3:-US}"
RAW_RETENTION_DAYS="${4:-90}"
SA_NAME="sa-bq-dbt-warehouse"

if [[ ! "$PROJECT_ID" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "GCP_PROJECT_ID inválido: $PROJECT_ID" >&2
  exit 1
fi
if [[ ! "$BUCKET_NAME" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]]; then
  echo "GCS_BUCKET_NAME inválido: $BUCKET_NAME" >&2
  exit 1
fi
if [[ ! "$LOCATION" =~ ^[A-Za-z0-9_-]{2,32}$ ]]; then
  echo "LOCATION inválido: $LOCATION" >&2
  exit 1
fi
if [[ ! "$RAW_RETENTION_DAYS" =~ ^[0-9]{1,4}$ ]] || (( RAW_RETENTION_DAYS < 1 || RAW_RETENTION_DAYS > 3650 )); then
  echo "RAW_RETENTION_DAYS inválido: $RAW_RETENTION_DAYS" >&2
  exit 1
fi

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud services enable bigquery.googleapis.com storage.googleapis.com bigquerydatapolicy.googleapis.com \
  --project="$PROJECT_ID" >/dev/null

if ! gcloud storage buckets describe "gs://${BUCKET_NAME}" --project="$PROJECT_ID" >/dev/null 2>&1; then
  gcloud storage buckets create "gs://${BUCKET_NAME}" \
    --project="$PROJECT_ID" \
    --location="$LOCATION" \
    --uniform-bucket-level-access \
    --public-access-prevention >/dev/null
fi

RAW_EXP_SEC=$((RAW_RETENTION_DAYS * 86400))
if ! bq show --project_id="$PROJECT_ID" "${PROJECT_ID}:raw_retail" >/dev/null 2>&1; then
  bq mk --dataset --location="$LOCATION" \
    --default_table_expiration="$RAW_EXP_SEC" \
    --label=owner:data-platform-team --label=domain:retail --label=classification:restricted_pii \
    "${PROJECT_ID}:raw_retail" >/dev/null
fi
if ! bq show --project_id="$PROJECT_ID" "${PROJECT_ID}:staging_retail" >/dev/null 2>&1; then
  bq mk --dataset --location="$LOCATION" \
    --label=owner:data-platform-team --label=domain:retail --label=classification:confidential_pseudonymized \
    "${PROJECT_ID}:staging_retail" >/dev/null
fi
if ! bq show --project_id="$PROJECT_ID" "${PROJECT_ID}:marts_retail" >/dev/null 2>&1; then
  bq mk --dataset --location="$LOCATION" \
    --label=owner:data-platform-team --label=domain:retail --label=classification:internal_analytics \
    "${PROJECT_ID}:marts_retail" >/dev/null
fi

SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
if ! gcloud iam service-accounts describe "$SA_EMAIL" --project="$PROJECT_ID" >/dev/null 2>&1; then
  gcloud iam service-accounts create "$SA_NAME" \
    --project="$PROJECT_ID" \
    --display-name="dbt BigQuery Warehouse Service Account" >/dev/null
  sleep 10
fi

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser" \
  --condition=None >/dev/null

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectViewer" >/dev/null

for stmt in \
  "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.raw_retail\` TO 'serviceAccount:${SA_EMAIL}';" \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.staging_retail\` TO 'serviceAccount:${SA_EMAIL}';" \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.marts_retail\` TO 'serviceAccount:${SA_EMAIL}';"
do
  bq query --nouse_legacy_sql --project_id="$PROJECT_ID" --location="$LOCATION" "$stmt" >/dev/null
done

echo "Recursos GCP/BigQuery aprovisionados y gobernados correctamente."
