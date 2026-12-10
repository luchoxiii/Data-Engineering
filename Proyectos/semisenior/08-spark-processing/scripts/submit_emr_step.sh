#!/usr/bin/env bash
set -euo pipefail

# Sube spark_job.py a S3 con SSE AES256 y envía Step endurecido a AWS EMR (OWASP A03 / CWE-78).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <EMR_CLUSTER_ID> <S3_BUCKET_NAME> [AWS_REGION] [RAW_PREFIX]" >&2
  exit 1
fi

CLUSTER_ID="$1"
BUCKET_NAME="$2"
REGION="${3:-us-east-1}"
RAW_PREFIX="${4:-raw}"
OUTPUT_PREFIX="curated/orders_analytics"
QUARANTINE_PREFIX="quarantine/orders_rejected"

if [[ ! "$CLUSTER_ID" =~ ^j-[A-Z0-9]{10,16}$ ]]; then
  echo "EMR_CLUSTER_ID inválido: $CLUSTER_ID" >&2
  exit 1
fi
if [[ ! "$BUCKET_NAME" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  echo "S3_BUCKET_NAME inválido: $BUCKET_NAME" >&2
  exit 1
fi
if [[ ! "$REGION" =~ ^[a-z]{2}(-[a-z]+)+-[0-9]$ ]]; then
  echo "AWS_REGION inválido: $REGION" >&2
  exit 1
fi
if [[ ! "$RAW_PREFIX" =~ ^[a-zA-Z0-9/_-]{1,120}$ ]]; then
  echo "RAW_PREFIX inválido: $RAW_PREFIX" >&2
  exit 1
fi

JOB_URI="s3://${BUCKET_NAME}/jobs/spark_job.py"
aws s3 cp src/spark_processing/spark_job.py "$JOB_URI" --region "$REGION" --sse AES256

STEP_FILE="$(mktemp)"
trap 'rm -f "$STEP_FILE"' EXIT

cat > "$STEP_FILE" <<EOF
[
  {
    "Name": "08-spark-processing-benchmark",
    "ActionOnFailure": "CONTINUE",
    "Type": "Spark",
    "Args": [
      "--deploy-mode", "cluster",
      "--conf", "spark.sql.adaptive.enabled=true",
      "--conf", "spark.sql.adaptive.skewJoin.enabled=true",
      "--conf", "spark.sql.ansi.enabled=true",
      "--conf", "spark.sql.sources.partitionOverwriteMode=dynamic",
      "--conf", "spark.sql.parquet.compression.codec=snappy",
      "--conf", "spark.hadoop.fs.s3a.server-side-encryption-algorithm=AES256",
      "${JOB_URI}",
      "--input-base", "s3a://${BUCKET_NAME}/${RAW_PREFIX}",
      "--output-base", "s3a://${BUCKET_NAME}/${OUTPUT_PREFIX}",
      "--quarantine-base", "s3a://${BUCKET_NAME}/${QUARANTINE_PREFIX}"
    ]
  }
]
EOF

aws emr add-steps \
  --cluster-id "$CLUSTER_ID" \
  --region "$REGION" \
  --steps "file://${STEP_FILE}"
echo "Step enviado correctamente a AWS EMR."
