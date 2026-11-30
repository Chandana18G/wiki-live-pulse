#!/usr/bin/env bash
# Wikipedia Live Pulse - run the PySpark history job on Dataproc Serverless.
#
# Run from the repo root in Google Cloud Shell:
#   bash batch/run_history.sh            # last 30 days
#   DAYS=7 bash batch/run_history.sh     # last 7 days
#
# Dataproc Serverless ("batches") = Spark without a cluster. Google starts the
# executors for this one job and removes them when it finishes, so there is no
# cluster to create, size or delete afterwards, and you pay only while the job
# runs (a few minutes for our data volume).
#
# The BigQuery connector: Dataproc Serverless runtime 2.1+ ships the
# spark-bigquery connector, so format("bigquery") works without extra jars.
# We pin --version=2.2 so the runtime (and connector) does not change under us.
#
# Prerequisites: silver_edits exists (infra/setup.sh). The job runs as the
# Compute Engine default service account; it needs BigQuery Data Editor +
# BigQuery Job User + BigQuery Read Session User on the project and read/write
# on the temp bucket (in many projects it already has the Editor role).
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null)}"
REGION="${REGION:-europe-west3}"
DATASET="${DATASET:-${BQ_DATASET:-wiki}}"   # same variable name as the other scripts
DAYS="${DAYS:-30}"
TEMP_BUCKET="${TEMP_BUCKET:-${PROJECT_ID}-wiki-temp}"
RUNTIME_VERSION="${RUNTIME_VERSION:-2.2}"
BATCH_ID="wiki-history-$(date -u +%Y%m%d-%H%M%S)"

if [[ -z "${PROJECT_ID}" ]]; then
  echo "No project set. Run: gcloud config set project <PROJECT_ID>" >&2
  exit 1
fi

cd "$(dirname "$0")/.."   # repo root, so batch/history_job.py resolves

echo "Project ${PROJECT_ID} | region ${REGION} | dataset ${DATASET} | days ${DAYS}"

# 1. APIs (no-op when already enabled).
gcloud services enable dataproc.googleapis.com bigquerystorage.googleapis.com \
  --project="${PROJECT_ID}"

# 2. Dataproc Serverless runs on the 'default' subnet of the region, which needs
#    Private Google Access to reach BigQuery and GCS (no-op when already on).
#    Not fatal: if your project has no 'default' network, pass --subnet=... to the
#    submit command below instead.
gcloud compute networks subnets update default --region="${REGION}" \
  --enable-private-ip-google-access --project="${PROJECT_ID}" \
  || echo "WARNING: could not enable Private Google Access on subnet 'default' in ${REGION}" >&2

# 3. Temp bucket: staging for the job file (--deps-bucket) and for the BigQuery
#    connector's indirect write (Spark writes files here, BigQuery loads them).
if ! gcloud storage buckets describe "gs://${TEMP_BUCKET}" --project="${PROJECT_ID}" >/dev/null 2>&1; then
  echo "Creating bucket gs://${TEMP_BUCKET}"
  gcloud storage buckets create "gs://${TEMP_BUCKET}" \
    --project="${PROJECT_ID}" --location="${REGION}" --uniform-bucket-level-access
fi

# 4. Submit the job and wait for it (prints the driver output with row counts).
gcloud dataproc batches submit pyspark batch/history_job.py \
  --project="${PROJECT_ID}" \
  --region="${REGION}" \
  --batch="${BATCH_ID}" \
  --version="${RUNTIME_VERSION}" \
  --deps-bucket="gs://${TEMP_BUCKET}" \
  -- \
  --project="${PROJECT_ID}" \
  --dataset="${DATASET}" \
  --temp-bucket="${TEMP_BUCKET}" \
  --days="${DAYS}"

echo
echo "Done. Check the results:"
echo "  bq query --use_legacy_sql=false 'SELECT * FROM ${DATASET}.gold_hourly_history ORDER BY date DESC, hour DESC LIMIT 24'"
echo "  bq query --use_legacy_sql=false 'SELECT * FROM ${DATASET}.gold_wiki_daily ORDER BY date DESC, edits DESC LIMIT 20'"
