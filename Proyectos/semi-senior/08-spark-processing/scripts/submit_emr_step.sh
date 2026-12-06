#!/usr/bin/env bash
set -euo pipefail

# Sube spark_job.py a S3 y envía Step a AWS EMR validando parámetros (OWASP A03 / CWE-78).
if [[ $# -lt 2 ]]; then
  echo "Uso: $0 <EMR_CLUSTER_ID> <S3_BUCKET_NAME> [AWS_REGION]" >&2
  exit 1
fi

CLUSTER_ID="$1"
BUCKET_NAME="$2"
REGION="${3:-us-east-1}"

if [[ ! "$CLUSTER_ID" =~ ^j-[A-Z0-9]{10,16}$ ]]; then
  echo "EMR_CLUSTER_ID inválido: $CLUSTER_ID" >&2
  exit 1
fi
if [[ ! "$BUCKET_NAME" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  echo "S3_BUCKET_NAME inválido: $BUCKET_NAME" >&2
  exit 1
fi
if [[ ! "$REGION" =~ ^[a-z]{2}-[a-z]+-[0-9]$ ]]; then
  echo "AWS_REGION inválido: $REGION" >&2
  exit 1
fi

aws s3 cp src/spark_processing/spark_job.py "s3://${BUCKET_NAME}/jobs/spark_job.py" --region "$REGION"

aws emr add-steps \
  --cluster-id "$CLUSTER_ID" \
  --region "$REGION" \
  --steps "[{\"Name\":\"08-spark-processing-benchmark\",\"ActionOnFailure\":\"CONTINUE\",\"Type\":\"Spark\",\"Args\":[\"--deploy-mode\",\"cluster\",\"--conf\",\"spark.sql.adaptive.enabled=true\",\"--conf\",\"spark.sql.adaptive.skewJoin.enabled=true\",\"s3://${BUCKET_NAME}/jobs/spark_job.py\"]}]"
