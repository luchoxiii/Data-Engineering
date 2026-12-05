#!/usr/bin/env bash
set -euo pipefail

# Aprovisiona GCS + datasets BigQuery + Service Account con mínimo privilegio (OWASP A01/A03).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <GCP_PROJECT_ID> <GCS_BUCKET_NAME> [LOCATION]" >&2
  exit 1
fi

PROJECT_ID="$1"
BUCKET_NAME="$2"
LOCATION="${3:-US}"
SA_NAME="sa-bq-dbt-warehouse"

if [[ ! "$PROJECT_ID" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]]; then
  echo "GCP_PROJECT_ID inválido: $PROJECT_ID" >&2
  exit 1
fi
if [[ ! "$BUCKET_NAME" =~ ^[a-z0-9][a-z0-9._-]{1,61}[a-z0-9]$ ]]; then
  echo "GCS_BUCKET_NAME inválido: $BUCKET_NAME" >&2
  exit 1
fi
if [[ ! "$LOCATION" =~ ^[A-Za-z0-9_-]{2,20}$ ]]; then
  echo "LOCATION inválido: $LOCATION" >&2
  exit 1
fi

gcloud config set project "$PROJECT_ID" >/dev/null
gcloud storage buckets create "gs://${BUCKET_NAME}" \
  --location="$LOCATION" \
  --uniform-bucket-level-access \
  --public-access-prevention >/dev/null

for ds in raw_retail staging_retail marts_retail; do
  bq mk --dataset --location="$LOCATION" "${PROJECT_ID}:${ds}" || true
done

SA_EMAIL="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"
gcloud iam service-accounts create "$SA_NAME" \
  --display-name="dbt BigQuery Warehouse Service Account" || true

gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/bigquery.jobUser" >/dev/null

gcloud storage buckets add-iam-policy-binding "gs://${BUCKET_NAME}" \
  --member="serviceAccount:${SA_EMAIL}" \
  --role="roles/storage.objectViewer" >/dev/null

bq query --use_legacy_sql=false --project_id="$PROJECT_ID" <<EOF
GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`${PROJECT_ID}.raw_retail\` TO 'serviceAccount:${SA_EMAIL}';
GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.staging_retail\` TO 'serviceAccount:${SA_EMAIL}';
GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`${PROJECT_ID}.marts_retail\` TO 'serviceAccount:${SA_EMAIL}';
EOF

echo "Recursos GCP/BigQuery aprovisionados correctamente."
