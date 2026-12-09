#!/usr/bin/env bash
# Cloud Monitoring for Wikipedia Live Pulse: alert policies, a log-based metric and a
# dashboard. Safe to run again: everything is matched by name and updated, not duplicated.
#
# WHAT IT PROVES
#   The pipeline is operable: the failure modes discussed in the report (consumer down,
#   consumer too slow, poison messages, HTTP errors) each have an automatic alert, and one
#   dashboard shows backlog, oldest-message age, dead letters and instances side by side.
#
# WHAT IT CREATES
#   Alert policies (JSON in scripts/ops/policies/, matched by displayName):
#     pubsub_oldest_unacked.json  oldest unacked message age > 5 min for 5 min (wiki-edits-processor)
#     pubsub_dead_letters.json    dead_letter_message_count > 0, or unread messages in wiki-edits-dlq-inspect
#     run_processor_down.json     wiki-processor has < 1 instance for 5 min (or no data for 10 min)
#     run_5xx.json                > 5 HTTP 5xx in 5 min from wiki-processor / wiki-dashboard
#   Log-based metric wiki_processor_bq_errors (processor log lines "BigQuery insert failed" /
#   "BigQuery rejected").
#   Dashboard "Wikipedia Live Pulse - pipeline health" (scripts/ops/dashboard.json); created
#   once, an existing one is left alone (edit it in the console, or delete it and re-run).
#   Optional e-mail notification channel: only if NOTIFY_EMAIL is set. Without it the
#   alerts still open incidents, visible in Monitoring > Alerting.
#
# DURATION   ~1 minute. Cost: free (alerting on Google Cloud metrics and one small
#            log-based metric stay within the free allotment for a project this size).
# SCREENSHOT for the report
#   - Monitoring > Alerting: the list of the four policies
#   - Monitoring > Dashboards > "Wikipedia Live Pulse - pipeline health", ideally during or
#     right after scripts/ops/backlog_test.sh (backlog ramp and drain, instance 1 -> 0 -> 1)
#   - an incident opened by backlog_test.sh (proves the alerts actually fire)
#
# Usage (Cloud Shell, repo root):
#   bash scripts/ops/setup_monitoring.sh
#   NOTIFY_EMAIL=you@example.com bash scripts/ops/setup_monitoring.sh
set -euo pipefail
# shellcheck source=scripts/ops/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
need gcloud python3
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
NOTIFY_EMAIL="${NOTIFY_EMAIL:-}"
LOG_METRIC="wiki_processor_bq_errors"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT

echo "== Project: $PROJECT_ID"
echo "== 1/5 Enabling the Monitoring and Logging APIs"
gcloud services enable monitoring.googleapis.com logging.googleapis.com

# ------------------------------------------------------------------ notification channel
CHANNEL=""
if [[ -n "$NOTIFY_EMAIL" ]]; then
  echo "== 2/5 E-mail notification channel for \$NOTIFY_EMAIL"
  # Notification channels are only in gcloud beta (policies are GA).
  CHANNEL="$(gcloud beta monitoring channels list \
    --filter="type=\"email\" AND labels.email_address=\"$NOTIFY_EMAIL\"" \
    --format='value(name)' --limit=1)"
  if [[ -z "$CHANNEL" ]]; then
    CHANNEL="$(gcloud beta monitoring channels create \
      --display-name="wiki-live-pulse alerts" --type=email \
      --channel-labels="email_address=$NOTIFY_EMAIL" --format='value(name)')"
    echo "   created $CHANNEL"
  else
    echo "   exists  $CHANNEL"
  fi
else
  echo "== 2/5 NOTIFY_EMAIL not set: no notification channel (incidents still show in the console)"
fi

# ------------------------------------------------------------------ log-based metric
echo "== 3/5 Log-based metric $LOG_METRIC"
LOG_FILTER='resource.type="cloud_run_revision" AND resource.labels.service_name="wiki-processor" AND textPayload=~"BigQuery (insert failed|rejected)"'
if gcloud logging metrics describe "$LOG_METRIC" >/dev/null 2>&1; then
  gcloud logging metrics update "$LOG_METRIC" --log-filter="$LOG_FILTER" \
    --description="wiki-processor: failed BigQuery writes (messages are nacked and retried)" >/dev/null
  echo "   updated"
else
  gcloud logging metrics create "$LOG_METRIC" --log-filter="$LOG_FILTER" \
    --description="wiki-processor: failed BigQuery writes (messages are nacked and retried)"
  echo "   created"
fi

# ------------------------------------------------------------------ alert policies
echo "== 4/5 Alert policies (scripts/ops/policies/*.json)"
for file in "$HERE"/policies/*.json; do
  # Add the notification channel (if any) to a temporary copy of the policy.
  out="$TMP/$(basename "$file")"
  python3 - "$file" "$out" "$CHANNEL" <<'PY'
import json, sys
src, dst, channel = sys.argv[1:4]
p = json.load(open(src))
p["notificationChannels"] = [channel] if channel else []
json.dump(p, open(dst, "w"))
PY
  name="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["displayName"])' "$file")"
  existing="$(gcloud monitoring policies list --filter="displayName=\"$name\"" \
    --format='value(name)' --limit=1)"
  if [[ -n "$existing" ]]; then
    gcloud monitoring policies update "$existing" --policy-from-file="$out" >/dev/null
    echo "   updated  $name"
  else
    gcloud monitoring policies create --policy-from-file="$out" >/dev/null
    echo "   created  $name"
  fi
done

# ------------------------------------------------------------------ dashboard
echo "== 5/5 Dashboard"
DASH_NAME="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["displayName"])' "$HERE/dashboard.json")"
DASH="$(gcloud monitoring dashboards list --filter="displayName=\"$DASH_NAME\"" \
  --format='value(name)' --limit=1)"
if [[ -n "$DASH" ]]; then
  echo "   exists   $DASH_NAME (left unchanged)"
else
  DASH="$(gcloud monitoring dashboards create --config-from-file="$HERE/dashboard.json" --format='value(name)')"
  echo "   created  $DASH_NAME"
fi
DASH_ID="${DASH##*/}"

echo
echo "Done. Open:"
echo "  Alerting:  https://console.cloud.google.com/monitoring/alerting?project=$PROJECT_ID"
echo "  Dashboard: https://console.cloud.google.com/monitoring/dashboards/builder/$DASH_ID?project=$PROJECT_ID"
echo "The log-based metric only starts counting from now; its chart stays empty until an error is logged."
