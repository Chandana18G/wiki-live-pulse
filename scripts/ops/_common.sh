#!/usr/bin/env bash
# Shared helpers for the scripts in scripts/ops/. Sourced, not run:
#   source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
# Same conventions as infra/*.sh: PROJECT_ID from the environment or gcloud config,
# REGION defaults to europe-west3, every gcloud call is pinned via CLOUDSDK_CORE_PROJECT.
# Needs: gcloud, bq, curl, python3 (all preinstalled in Cloud Shell).

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"
BQ_DATASET="${BQ_DATASET:-wiki}"
TOPIC="wiki-edits"
SUBSCRIPTION="wiki-edits-processor"
DLQ_TOPIC="${TOPIC}-dlq"
DLQ_SUB="${TOPIC}-dlq-inspect"
PROCESSOR_SERVICE="wiki-processor"

# Older gcloud versions print "(unset)" instead of nothing.
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi
export CLOUDSDK_CORE_PROJECT="$PROJECT_ID"

retry() {   # retry <command...>: up to 5 tries with growing pauses
  local i
  for i in 1 2 3 4 5; do
    if "$@" >/dev/null; then return 0; fi
    echo "   (retrying in $((i * 5))s ...)" >&2
    sleep $((i * 5))
  done
  echo "Command failed after 5 tries: $*" >&2
  return 1
}

need() {    # need <tool...>: fail early with a clear message
  local t
  for t in "$@"; do
    command -v "$t" >/dev/null 2>&1 || { echo "Missing tool: $t (run this in Cloud Shell)" >&2; exit 1; }
  done
}

utc_now()      { date -u +%Y-%m-%dT%H:%M:%SZ; }
utc_minus()    { date -u -d "-$1 seconds" +%Y-%m-%dT%H:%M:%SZ; }   # GNU date (Cloud Shell)
epoch_of()     { date -u -d "$1" +%s; }

bq_scalar() {  # bq_scalar <standard SQL>: prints the single value of a one-cell result
  bq --project_id="$PROJECT_ID" --location="$REGION" query --use_legacy_sql=false \
     --format=csv --quiet "$1" | tail -n 1
}

# Latest point of a Cloud Monitoring metric for one Pub/Sub subscription, via the REST API
# (projects.timeSeries.list). Prints "<value> <point end time>" or "n/a -" when no data yet.
# Pub/Sub metrics are sampled every 60 s and can lag up to ~2-4 min behind real time.
#   sub_metric <metric short name> <subscription id>
#   e.g. sub_metric num_undelivered_messages wiki-edits-processor
sub_metric() {
  local metric="$1" sub="$2" token
  token="$(gcloud auth print-access-token)"
  curl -sS -G "https://monitoring.googleapis.com/v3/projects/$PROJECT_ID/timeSeries" \
    -H "Authorization: Bearer $token" \
    --data-urlencode "filter=metric.type=\"pubsub.googleapis.com/subscription/$metric\" AND resource.labels.subscription_id=\"$sub\"" \
    --data-urlencode "interval.startTime=$(utc_minus 600)" \
    --data-urlencode "interval.endTime=$(utc_now)" \
  | python3 -c '
import json, sys
d = json.load(sys.stdin)
if "error" in d:
    sys.stderr.write("Monitoring API error: %s\n" % d["error"].get("message"))
    print("n/a -"); sys.exit(0)
best = None
for ts in d.get("timeSeries", []):
    for p in ts.get("points", []):           # newest point first
        v = p["value"]
        val = v.get("int64Value", v.get("doubleValue"))
        end = p["interval"]["endTime"]
        if best is None or end > best[1]:
            best = (val, end)
        break
print("%s %s" % best if best else "n/a -")
'
}
