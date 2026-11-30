#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

: "${GCP_PROJECT:?Defina GCP_PROJECT}"
: "${REGION:?Defina REGION}"
: "${GCS_BUCKET:?Defina GCS_BUCKET}"
: "${BQ_DATASET:?Defina BQ_DATASET}"
: "${BQ_LOCATION:?Defina BQ_LOCATION}"
: "${PIPELINE_SA:?Defina PIPELINE_SA com o e-mail da service account do job}"

JOB_NAME="${PIPELINE_JOB:-nyc-taxi-pipeline}"

gcloud run jobs deploy "${JOB_NAME}" \
  --project "${GCP_PROJECT}" \
  --region "${REGION}" \
  --source . \
  --service-account "${PIPELINE_SA}" \
  --task-timeout 3600 \
  --max-retries 1 \
  --cpu 1 \
  --memory 2Gi \
  --set-env-vars "GCP_PROJECT=${GCP_PROJECT},GCS_BUCKET=${GCS_BUCKET},BQ_DATASET=${BQ_DATASET},BQ_LOCATION=${BQ_LOCATION}"
