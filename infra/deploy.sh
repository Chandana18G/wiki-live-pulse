#!/usr/bin/env bash
# Build the Docker images with Cloud Build and deploy them to Cloud Run.
# No local Docker needed. Run after infra/setup.sh:
#
#   bash infra/deploy.sh                 # producer + processor + dashboard
#   bash infra/deploy.sh dashboard       # only one (or several) of them
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"
BQ_DATASET="${BQ_DATASET:-wiki}"
REPO="wiki"
TAG="$(date +%Y%m%d-%H%M%S)"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi
export CLOUDSDK_CORE_PROJECT="$PROJECT_ID"

IMAGE_BASE="$REGION-docker.pkg.dev/$PROJECT_ID/$REPO"
if [[ $# -gt 0 ]]; then TARGETS=("$@"); else TARGETS=(producer processor dashboard); fi

# Check all targets before building anything.
for t in "${TARGETS[@]}"; do
  case "$t" in
    producer|processor|dashboard) ;;
    *) echo "Unknown target: $t (use producer, processor or dashboard)" >&2; exit 1 ;;
  esac
done

build() {   # build <folder>: Cloud Build image, sets IMAGE
  IMAGE="$IMAGE_BASE/$1:$TAG"
  echo "== Building $IMAGE"
  gcloud builds submit "$ROOT/$1" --tag "$IMAGE" --quiet
}

# producer and processor are long-running stream workers, not request handlers:
#   --no-cpu-throttling  keeps the CPU on between requests
#   --min-instances 1    keeps one instance always running
#   --max-instances 1    one stream reader is enough (and avoids duplicate producers)
deploy_worker() {   # deploy_worker <name> <service account> <env vars>
  local name="$1" sa="$2" env="$3"
  build "$name"
  echo "== Deploying wiki-$name"
  gcloud run deploy "wiki-$name" \
    --image "$IMAGE" --region "$REGION" \
    --service-account "$sa@$PROJECT_ID.iam.gserviceaccount.com" \
    --set-env-vars "$env" \
    --no-cpu-throttling --min-instances 1 --max-instances 1 \
    --cpu 1 --memory 512Mi \
    --no-allow-unauthenticated \
    --quiet
}

# The dashboard is request-driven: it scales to zero when nobody looks at it.
#   --allow-unauthenticated  public URL for the demo (it only shows aggregated data)
#   --cpu-throttling         CPU only while a request is handled (default, cheapest)
#   --session-affinity       Streamlit keeps session state per instance
#   --timeout 3600           Streamlit uses a long-lived websocket per browser tab
deploy_dashboard() {
  build dashboard
  echo "== Deploying wiki-dashboard"
  gcloud run deploy wiki-dashboard \
    --image "$IMAGE" --region "$REGION" \
    --service-account "wiki-dashboard@$PROJECT_ID.iam.gserviceaccount.com" \
    --set-env-vars "PROJECT_ID=$PROJECT_ID,BQ_DATASET=$BQ_DATASET" \
    --cpu-throttling --min-instances 0 --max-instances 2 \
    --cpu 1 --memory 1Gi --port 8080 \
    --session-affinity --timeout 3600 \
    --allow-unauthenticated \
    --quiet
}

# The processor writes columns added after the first release (e.g. publish_ts).
# Apply the idempotent schema migration first, or BigQuery would reject its rows.
migrate() {
  echo "== Applying BigQuery schema migrations (sql/04_migrations.sql)"
  bq --project_id="$PROJECT_ID" --location="$REGION" query --use_legacy_sql=false --quiet \
    < "$ROOT/sql/04_migrations.sql" >/dev/null
}

for t in "${TARGETS[@]}"; do
  case "$t" in
    producer)  deploy_worker producer  wiki-producer  "PROJECT_ID=$PROJECT_ID,TOPIC_ID=wiki-edits" ;;
    processor) migrate
               deploy_worker processor wiki-processor "PROJECT_ID=$PROJECT_ID,SUBSCRIPTION_ID=wiki-edits-processor,BQ_DATASET=$BQ_DATASET" ;;
    dashboard) deploy_dashboard ;;
  esac
done

echo
echo "Deployed: ${TARGETS[*]}. Check:"
echo "  gcloud run services list --region $REGION"
echo "  bq query --use_legacy_sql=false 'SELECT COUNT(*) FROM $BQ_DATASET.silver_edits'"

if gcloud run services describe wiki-dashboard --region "$REGION" >/dev/null 2>&1; then
  echo
  echo "Dashboard: $(gcloud run services describe wiki-dashboard --region "$REGION" --format='value(status.url)')"
fi
