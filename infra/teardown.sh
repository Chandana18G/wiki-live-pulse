#!/usr/bin/env bash
# Remove the Cloud Run services so they cost nothing.
# Keeps all data: Pub/Sub topic + subscription, BigQuery tables, images and buckets.
#   bash infra/teardown.sh
set -euo pipefail
PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi
export CLOUDSDK_CORE_PROJECT="$PROJECT_ID"

for s in wiki-producer wiki-processor wiki-dashboard; do
  if gcloud run services describe "$s" --region "$REGION" >/dev/null 2>&1; then
    echo "== Deleting $s"
    gcloud run services delete "$s" --region "$REGION" --quiet
  else
    echo "== $s not deployed, skipped"
  fi
done
echo "Cloud Run services removed (data kept). Redeploy any time with: bash infra/deploy.sh"
