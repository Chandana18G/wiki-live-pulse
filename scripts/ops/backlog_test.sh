#!/usr/bin/env bash
# Backlog-drain test: stop the consumer, let Pub/Sub buffer the stream, restart it and
# measure how fast the backlog is caught up.
#
# WHAT IT PROVES
#   1. Fault tolerance: while wiki-processor is down nothing is lost - the producer keeps
#      publishing and Pub/Sub holds the backlog (decoupling, ack-after-write).
#   2. Catch-up capacity: after restart one processor instance drains M minutes of backlog
#      while the live stream keeps flowing. The script prints the peak backlog, the drain
#      time and the implied catch-up throughput (messages/s) for the report.
#
# HOW THE PROCESSOR IS PAUSED (and why this method)
#   Cloud Run manual scaling: `gcloud run services update wiki-processor --scaling=0`.
#   Docs: https://cloud.google.com/run/docs/configuring/services/manual-scaling
#     "Specify a value of 0 to disable the service. Specify a value of auto to use the
#      default Cloud Run autoscaling behavior." Changing the scaling mode does NOT create a
#      new revision, and revision-level min/max instances are ignored while it is manual.
#   Rejected alternatives: --min-instances 0 is not a pause (a pull worker with
#   --no-cpu-throttling may keep running or be restarted by health checks);
#   --max-instances 0 is not a valid value; deleting the service would lose its config.
#   Restore: `--scaling=auto`, then the exact original revision settings read before the
#   pause (deploy.sh uses --no-cpu-throttling --min-instances 1 --max-instances 1).
#   A trap restores them on ANY exit (Ctrl+C, error, normal end).
#
# HOW IT MEASURES
#   Cloud Monitoring REST API (timeSeries.list, curl + gcloud auth print-access-token),
#   every 30 s: pubsub subscription/num_undelivered_messages and
#   subscription/oldest_unacked_message_age for wiki-edits-processor. Pub/Sub metrics are
#   sampled every 60 s and lag ~2-4 min, so times are taken from the metric points, not
#   from the wall clock. "Drained" = oldest unacked message age <= DRAIN_AGE (default 60 s).
#   All samples are also written to backlog_<timestamp>.csv (for a chart in the report).
#
# DURATION   M (default 10) minutes of pause + ~5-10 min until drained and visible in the
#            metrics. Total ~20-25 min. Cost: cents (one Cloud Run instance, as normal).
# NOTE       the alert policies from setup_monitoring.sh (oldest unacked > 5 min, processor
#            has no instance) WILL fire during this test - a good screenshot, not a bug.
# SCREENSHOT for the report
#   - the terminal summary (peak backlog, drain time, msgs/s)
#   - Pub/Sub > wiki-edits-processor > Metrics: "Unacked messages" and "Oldest unacked
#     message age" over the test (ramp up during the pause, drop after restart)
#   - Cloud Run > wiki-processor > Metrics: instance count 1 -> 0 -> 1
#   - optional: the alert incidents in Monitoring > Alerting
#
# Usage (Cloud Shell, repo root):
#   bash scripts/ops/backlog_test.sh          # 10-minute pause
#   bash scripts/ops/backlog_test.sh 15       # 15-minute pause
set -euo pipefail
# shellcheck source=scripts/ops/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
need gcloud curl python3 date

PAUSE_MIN="${1:-${PAUSE_MIN:-10}}"
DRAIN_AGE="${DRAIN_AGE:-60}"          # seconds; drained when oldest unacked age <= this
MAX_DRAIN_MIN="${MAX_DRAIN_MIN:-30}"  # give up waiting for the drain after this long
POLL=30
CSV="${OUT_DIR:-.}/backlog_$(date -u +%Y%m%d-%H%M%S).csv"

if ! [[ "$PAUSE_MIN" =~ ^[0-9]+$ ]] || (( PAUSE_MIN < 1 )); then
  echo "Pause minutes must be a whole number >= 1 (got '$PAUSE_MIN')" >&2
  exit 1
fi
echo "== Project: $PROJECT_ID   Region: $REGION   Service: $PROCESSOR_SERVICE   Pause: $PAUSE_MIN min"

# ------------------------------------------------------------------ original settings
# Read the current revision template so we can restore exactly what was deployed.
# Fail BEFORE touching anything if the service or subscription is missing.
if ! SVC_JSON="$(gcloud run services describe "$PROCESSOR_SERVICE" --region "$REGION" --format=json)"; then
  echo "Cloud Run service $PROCESSOR_SERVICE not found in $REGION (project $PROJECT_ID). Nothing changed." >&2
  exit 1
fi
if ! gcloud pubsub subscriptions describe "$SUBSCRIPTION" >/dev/null; then
  echo "Subscription $SUBSCRIPTION not found (project $PROJECT_ID). Nothing changed." >&2
  exit 1
fi
read -r ORIG_MIN ORIG_MAX ORIG_THROTTLE <<<"$(
  python3 -c '
import json, sys
a = json.load(sys.stdin)["spec"]["template"]["metadata"].get("annotations", {})
print(a.get("autoscaling.knative.dev/minScale", "1"),
      a.get("autoscaling.knative.dev/maxScale", "1"),
      a.get("run.googleapis.com/cpu-throttling", "false"))
' <<<"$SVC_JSON")"
# Fall back to the values deploy.sh uses if the annotations were unreadable.
[[ "$ORIG_MIN" =~ ^[0-9]+$ ]] || ORIG_MIN=1
[[ "$ORIG_MAX" =~ ^[0-9]+$ ]] || ORIG_MAX=1
if [[ "$ORIG_THROTTLE" == "false" ]]; then THROTTLE_FLAG="--no-cpu-throttling"; else THROTTLE_FLAG="--cpu-throttling"; fi
echo "   original: $THROTTLE_FLAG --min-instances $ORIG_MIN --max-instances $ORIG_MAX (automatic scaling)"

PAUSED=0
restore() {
  [[ "$PAUSED" == "1" ]] || return 0
  echo
  echo "== Restoring $PROCESSOR_SERVICE: --scaling=auto $THROTTLE_FLAG --min-instances $ORIG_MIN --max-instances $ORIG_MAX"
  retry gcloud run services update "$PROCESSOR_SERVICE" --region "$REGION" --scaling=auto --quiet
  retry gcloud run services update "$PROCESSOR_SERVICE" --region "$REGION" \
    "$THROTTLE_FLAG" --min-instances "$ORIG_MIN" --max-instances "$ORIG_MAX" --quiet
  PAUSED=0   # only after both updates succeeded, so the exit trap can still retry
  echo "   restored at $(utc_now)"
}
on_exit() {
  local rc=$?
  if [[ "$PAUSED" == "1" ]]; then
    echo "!! Exiting early - restoring the processor first" >&2
    restore || echo "!! RESTORE FAILED. Run: gcloud run services update $PROCESSOR_SERVICE --region $REGION --scaling=auto" >&2
  fi
  exit "$rc"
}
trap on_exit EXIT
trap 'exit 130' INT TERM
trap 'exit 129' HUP   # Cloud Shell disconnect: still restore the processor (better: run inside tmux)

echo "phase,wall_utc,undelivered,undelivered_point_utc,oldest_age_s,oldest_age_point_utc" >"$CSV"
sample() {   # sample <phase>: one line to screen and CSV; sets U, U_AT, AGE, AGE_AT
  read -r U U_AT <<<"$(sub_metric num_undelivered_messages "$SUBSCRIPTION")"
  read -r AGE AGE_AT <<<"$(sub_metric oldest_unacked_message_age "$SUBSCRIPTION")"
  printf '   %-7s %s  backlog=%-8s oldest_age=%-6ss  (metric points %s / %s)\n' \
    "$1" "$(date -u +%H:%M:%S)" "$U" "$AGE" "${U_AT:11:8}" "${AGE_AT:11:8}"
  echo "$1,$(utc_now),$U,$U_AT,$AGE,$AGE_AT" >>"$CSV"
}

# ------------------------------------------------------------------ baseline
echo "== Baseline"
sample before

# ------------------------------------------------------------------ pause
echo "== Pausing $PROCESSOR_SERVICE (manual scaling to 0 instances)"
PAUSED=1
gcloud run services update "$PROCESSOR_SERVICE" --region "$REGION" --scaling=0 --quiet
PAUSE_AT="$(utc_now)"
echo "   paused at $PAUSE_AT; backlog builds for $PAUSE_MIN min"
end=$(( $(date -u +%s) + PAUSE_MIN * 60 ))
PEAK=0
while (( $(date -u +%s) < end )); do
  sleep "$POLL"
  sample paused
  [[ "$U" =~ ^[0-9]+$ ]] && (( U > PEAK )) && PEAK="$U"
done

# ------------------------------------------------------------------ restore + drain
if ! restore; then
  echo "!! RESTORE FAILED. Run: gcloud run services update $PROCESSOR_SERVICE --region $REGION --scaling=auto $THROTTLE_FLAG --min-instances $ORIG_MIN --max-instances $ORIG_MAX" >&2
  exit 1
fi
RESUME_AT="$(utc_now)"
RESUME_EPOCH="$(epoch_of "$RESUME_AT")"
DRAINED_AT=""
give_up=$(( RESUME_EPOCH + MAX_DRAIN_MIN * 60 ))
echo "== Watching the drain (every ${POLL}s, drained when oldest unacked age <= ${DRAIN_AGE}s)"
while (( $(date -u +%s) < give_up )); do
  sleep "$POLL"
  sample drain
  [[ "$U" =~ ^[0-9]+$ ]] && (( U > PEAK )) && PEAK="$U"   # metric lag: peak may show up now
  if [[ "$AGE" =~ ^[0-9]+$ && "$AGE_AT" != "-" ]] && (( AGE <= DRAIN_AGE )) \
     && (( $(epoch_of "$AGE_AT") > RESUME_EPOCH + 60 )); then
    DRAINED_AT="$AGE_AT"
    break
  fi
done

# ------------------------------------------------------------------ summary
echo
echo "+--------------------------------+------------------------------+"
printf '| %-30s | %-28s |\n' "paused at (UTC)"   "$PAUSE_AT"
printf '| %-30s | %-28s |\n' "restored at (UTC)" "$RESUME_AT"
printf '| %-30s | %-28s |\n' "peak backlog (messages)" "$PEAK"
if [[ -n "$DRAINED_AT" ]]; then
  DRAIN_S=$(( $(epoch_of "$DRAINED_AT") - RESUME_EPOCH ))
  RATE="n/a"
  (( DRAIN_S > 0 && PEAK > 0 )) && RATE="$(python3 -c "print(round($PEAK / $DRAIN_S, 1))")"
  printf '| %-30s | %-28s |\n' "drained (metric point, UTC)" "$DRAINED_AT"
  printf '| %-30s | %-28s |\n' "drain time incl. cold start" "${DRAIN_S} s"
  printf '| %-30s | %-28s |\n' "catch-up rate (backlog/drain)" "~$RATE msg/s (+ live stream)"
else
  printf '| %-30s | %-28s |\n' "drained" "NOT within $MAX_DRAIN_MIN min"
fi
echo "+--------------------------------+------------------------------+"
echo "Samples: $CSV"
echo "Note: drain time has ~1 min resolution (Pub/Sub metrics are sampled every 60 s)."
[[ -n "$DRAINED_AT" ]] || exit 2
