#!/usr/bin/env bash
set -euo pipefail

: "${GCP_PROJECT:?Defina GCP_PROJECT}"
: "${REGION:?Defina REGION}"
: "${SCHEDULER_SA:?Defina SCHEDULER_SA com o e-mail da service account do Scheduler}"

JOB_NAME="${PIPELINE_JOB:-nyc-taxi-pipeline}"
SCHEDULE="${SCHEDULE:-0 8 3 * *}"
TIME_ZONE="${TIME_ZONE:-America/New_York}"
URI="https://${REGION}-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/${GCP_PROJECT}/jobs/${JOB_NAME}:run"

gcloud scheduler jobs create http "${JOB_NAME}-monthly" \
  --project "${GCP_PROJECT}" \
  --location "${REGION}" \
  --schedule "${SCHEDULE}" \
  --time-zone "${TIME_ZONE}" \
  --uri "${URI}" \
  --http-method POST \
  --oauth-service-account-email "${SCHEDULER_SA}"
