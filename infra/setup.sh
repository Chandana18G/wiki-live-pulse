#!/usr/bin/env bash
# One-time GCP setup for Wikipedia Live Pulse.
# Easiest place to run it: Google Cloud Shell (gcloud, bq and docker are preinstalled).
#
#   gcloud config set project <YOUR_PROJECT_ID>
#   bash infra/setup.sh
#
# Safe to run again: existing resources are kept, IAM bindings are only added.
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"          # Frankfurt
TOPIC="wiki-edits"
SUBSCRIPTION="wiki-edits-processor"
REPO="wiki"
TEMP_BUCKET="${PROJECT_ID}-wiki-temp"     # staging bucket for the Dataproc history job
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Older gcloud versions print "(unset)" instead of nothing.
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi
# Make every gcloud call below use this project, even if PROJECT_ID came from the environment.
export CLOUDSDK_CORE_PROJECT="$PROJECT_ID"
echo "== Project: $PROJECT_ID   Region: $REGION"

sa_email() { echo "$1@$PROJECT_ID.iam.gserviceaccount.com"; }

# New service accounts take a few seconds to become visible to IAM, so the first
# policy binding can fail with "does not exist". Retry a few times.
retry() {
  local i
  for i in 1 2 3 4 5; do
    if "$@" >/dev/null; then return 0; fi
    echo "   (retrying in $((i * 5))s ...)" >&2
    sleep $((i * 5))
  done
  echo "Command failed after 5 tries: $*" >&2
  return 1
}

grant_project_role() {   # grant_project_role <member> <role>
  retry gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="$1" --role="$2" --condition=None
}

echo "== 1/8 Enabling APIs (can take a minute the first time)"
gcloud services enable \
  pubsub.googleapis.com run.googleapis.com bigquery.googleapis.com \
  artifactregistry.googleapis.com cloudbuild.googleapis.com \
  dataproc.googleapis.com compute.googleapis.com storage.googleapis.com \
  bigquerystorage.googleapis.com

echo "== 2/8 Pub/Sub topic (7-day retention, so we can replay) and subscription"
gcloud pubsub topics describe "$TOPIC" >/dev/null 2>&1 || \
  gcloud pubsub topics create "$TOPIC" --message-retention-duration=7d
gcloud pubsub subscriptions describe "$SUBSCRIPTION" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$SUBSCRIPTION" --topic="$TOPIC" \
    --ack-deadline=60 --message-retention-duration=7d --retain-acked-messages

# Dead-letter topic: a message that keeps failing (nacked by the processor) is moved
# there after DLQ_MAX_ATTEMPTS deliveries instead of being retried forever. Retries back
# off exponentially from 10 s to 10 min, so ~15 attempts cover a BigQuery outage of
# roughly 1.5-2 hours before healthy messages would be dead-lettered. Messages in the
# inspect subscription can be republished to the main topic once the cause is fixed.
DLQ_TOPIC="${TOPIC}-dlq"
DLQ_SUB="${TOPIC}-dlq-inspect"
DLQ_MAX_ATTEMPTS="${DLQ_MAX_ATTEMPTS:-15}"
gcloud pubsub topics describe "$DLQ_TOPIC" >/dev/null 2>&1 || \
  gcloud pubsub topics create "$DLQ_TOPIC" --message-retention-duration=7d
gcloud pubsub subscriptions describe "$DLQ_SUB" >/dev/null 2>&1 || \
  gcloud pubsub subscriptions create "$DLQ_SUB" --topic="$DLQ_TOPIC" \
    --message-retention-duration=7d
# The Pub/Sub service agent forwards dead letters: it must publish to the DLQ topic
# and subscribe to (= ack from) the main subscription.
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
PUBSUB_AGENT="service-$PROJECT_NUMBER@gcp-sa-pubsub.iam.gserviceaccount.com"
retry gcloud pubsub topics add-iam-policy-binding "$DLQ_TOPIC" \
  --member="serviceAccount:$PUBSUB_AGENT" --role=roles/pubsub.publisher
retry gcloud pubsub subscriptions add-iam-policy-binding "$SUBSCRIPTION" \
  --member="serviceAccount:$PUBSUB_AGENT" --role=roles/pubsub.subscriber
gcloud pubsub subscriptions update "$SUBSCRIPTION" \
  --dead-letter-topic="$DLQ_TOPIC" --max-delivery-attempts="$DLQ_MAX_ATTEMPTS" \
  --min-retry-delay=10s --max-retry-delay=600s >/dev/null
echo "   dead-letter topic $DLQ_TOPIC after $DLQ_MAX_ATTEMPTS attempts (inspect: $DLQ_SUB)"

echo "== 3/8 BigQuery dataset, tables and gold views"
# CREATE ... IF NOT EXISTS / CREATE OR REPLACE VIEW, so this is safe to re-run.
# sql/03_history.sql is NOT run here: the history tables are produced by the
# Dataproc batch job (bash batch/run_history.sh), which needs data in silver first.
# 03_history.sql is the SQL-only alternative to that job and can be run by hand later.
bq --project_id="$PROJECT_ID" --location="$REGION" query --use_legacy_sql=false \
  < "$ROOT/sql/01_create_tables.sql"
# Schema changes for tables created by an earlier version (e.g. publish_ts).
bq --project_id="$PROJECT_ID" --location="$REGION" query --use_legacy_sql=false \
  < "$ROOT/sql/04_migrations.sql"
bq --project_id="$PROJECT_ID" --location="$REGION" query --use_legacy_sql=false \
  < "$ROOT/sql/02_gold_views.sql"

echo "== 4/8 Artifact Registry repository for our Docker images"
gcloud artifacts repositories describe "$REPO" --location="$REGION" >/dev/null 2>&1 || \
  gcloud artifacts repositories create "$REPO" --repository-format=docker --location="$REGION"

echo "== 5/8 Service accounts (one per component, least privilege)"
for sa in wiki-producer wiki-processor wiki-dashboard; do
  gcloud iam service-accounts describe "$(sa_email "$sa")" >/dev/null 2>&1 || \
    gcloud iam service-accounts create "$sa" --display-name="$sa"
done
PRODUCER_SA="$(sa_email wiki-producer)"
PROCESSOR_SA="$(sa_email wiki-processor)"
DASHBOARD_SA="$(sa_email wiki-dashboard)"

echo "== 6/8 Permissions for the Cloud Run services"
# producer may only publish to the topic
retry gcloud pubsub topics add-iam-policy-binding "$TOPIC" \
  --member="serviceAccount:$PRODUCER_SA" --role=roles/pubsub.publisher
# processor may only read its subscription ...
retry gcloud pubsub subscriptions add-iam-policy-binding "$SUBSCRIPTION" \
  --member="serviceAccount:$PROCESSOR_SA" --role=roles/pubsub.subscriber
# ... and write BigQuery tables (streaming inserts, no query jobs)
grant_project_role "serviceAccount:$PROCESSOR_SA" roles/bigquery.dataEditor
# dashboard only reads: view data + run query jobs
grant_project_role "serviceAccount:$DASHBOARD_SA" roles/bigquery.dataViewer
grant_project_role "serviceAccount:$DASHBOARD_SA" roles/bigquery.jobUser

echo "== 7/8 Build and batch permissions (Compute Engine default service account)"
# New projects run Cloud Build and Dataproc Serverless as the Compute Engine default
# service account, which may not have the roles it needs (org policies can block the
# automatic Editor grant). Grant exactly what the build and the history job use.
PROJECT_NUMBER="$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')"
COMPUTE_SA="$PROJECT_NUMBER-compute@developer.gserviceaccount.com"
if gcloud iam service-accounts describe "$COMPUTE_SA" >/dev/null 2>&1; then
  for role in roles/cloudbuild.builds.builder roles/dataproc.worker \
              roles/bigquery.dataEditor roles/bigquery.jobUser roles/bigquery.readSessionUser; do
    grant_project_role "serviceAccount:$COMPUTE_SA" "$role"
  done
else
  echo "   Compute Engine default service account not found yet; skipped."
  echo "   Re-run this script in a minute if Cloud Build or Dataproc report permission errors."
fi

echo "== 8/8 Dataproc Serverless prerequisites (temp bucket, Private Google Access)"
gcloud storage buckets describe "gs://$TEMP_BUCKET" >/dev/null 2>&1 || \
  gcloud storage buckets create "gs://$TEMP_BUCKET" --location="$REGION" \
    --uniform-bucket-level-access
# Dataproc Serverless runs on the 'default' subnet and requires Private Google Access.
gcloud compute networks subnets update default --region="$REGION" \
  --enable-private-ip-google-access >/dev/null 2>&1 || \
  echo "   Could not enable Private Google Access on subnet 'default' in $REGION." \
       "Enable it in VPC network > Subnets before running the history job."

echo
echo "Setup done. Next: bash infra/deploy.sh"
echo "Reminder: set a budget alert in the console (Billing > Budgets & alerts)."
