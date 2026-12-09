#!/usr/bin/env bash
# Kappa replay proof: re-process the last N minutes of the event log and show that the
# pipeline is idempotent.
#
# WHAT IT PROVES
#   Pub/Sub keeps the event log (7-day retention), so "reprocessing" is just a seek of the
#   subscription back in time (Kappa architecture). The processor writes every replayed
#   message again, so wiki.silver_edits (raw, at-least-once) GROWS for the replayed window,
#   while wiki.silver_edits_dedup (one row per Wikipedia event id) stays EXACTLY THE SAME.
#   That is the at-least-once + dedup claim, measured.
#
# HOW IT WORKS
#   1. Checks that acked messages can be replayed (subscription retainAckedMessages and/or
#      topic retention); enables --retain-acked-messages on the subscription if it is off.
#   2. Window = Pub/Sub publish time (column publish_ts) from T0-N min to T0-SETTLE min.
#      The last SETTLE minutes are left out so rows still in flight at T0 do not count.
#   3. Counts raw rows, distinct event ids and dedup rows for that window (BEFORE).
#   4. gcloud pubsub subscriptions seek wiki-edits-processor --time=<T0 - N min>
#   5. Re-counts every 30 s until the raw count stops growing (or WAIT_SECONDS passes),
#      then prints a BEFORE / AFTER table.
#
# DURATION   ~3-6 minutes (the seek takes up to ~1 min to apply, then the replayed
#            N minutes drain in a minute or two; max WAIT_SECONDS, default 8 min).
#            If retainAckedMessages had to be switched on and the topic has no
#            retention, the script stops and asks you to re-run after N+1 minutes.
# COST       a few BigQuery queries over 1-2 daily partitions + N minutes of extra streaming
#            inserts (10 min ~ 10-15k rows) - negligible.
# SCREENSHOT for the report
#   - the final BEFORE/AFTER table in the terminal (the key evidence)
#   - Cloud Console > Pub/Sub > Subscriptions > wiki-edits-processor > Metrics: the spike in
#     "Unacked messages" right after the seek, and how quickly it drains
#   - optional: the dashboard's edits/min chart, which must NOT show a bump (reads dedup data)
#
# Usage (Cloud Shell, repo root):
#   bash scripts/ops/replay_demo.sh            # replay the last 10 minutes
#   bash scripts/ops/replay_demo.sh 20         # replay the last 20 minutes
#   WAIT_SECONDS=600 bash scripts/ops/replay_demo.sh
set -euo pipefail
# shellcheck source=scripts/ops/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
need gcloud bq python3 date

MINUTES="${1:-${MINUTES:-10}}"
SETTLE_MIN="${SETTLE_MIN:-2}"          # newest minutes left out of the window
WAIT_SECONDS="${WAIT_SECONDS:-480}"    # max time to wait for the replay to land
POLL=30

if ! [[ "$MINUTES" =~ ^[0-9]+$ ]] || (( MINUTES <= SETTLE_MIN + 1 )); then
  echo "MINUTES must be a whole number > $((SETTLE_MIN + 1)) (got '$MINUTES')" >&2
  exit 1
fi
echo "== Project: $PROJECT_ID   Subscription: $SUBSCRIPTION   Replay: last $MINUTES min"

# ------------------------------------------------------------------ 1. replay prerequisites
# Pub/Sub docs (https://cloud.google.com/pubsub/docs/replay-overview): to seek to a past time
# and get ACKED messages again, either the topic must retain messages or the subscription
# must retain acked messages. infra/setup.sh sets 7-day topic retention but not
# retainAckedMessages, and the quickstart asks for the subscription setting, so we make
# sure it is on as well.
RETAIN_ACKED="$(gcloud pubsub subscriptions describe "$SUBSCRIPTION" --format='value(retainAckedMessages)')"
TOPIC_RETENTION="$(gcloud pubsub topics describe "$TOPIC" --format='value(messageRetentionDuration)')"
echo "   topic retention: ${TOPIC_RETENTION:-none}   subscription retainAckedMessages: ${RETAIN_ACKED:-False}"
if [[ "${RETAIN_ACKED,,}" != "true" ]]; then
  echo "== Enabling --retain-acked-messages on $SUBSCRIPTION (7 days, small storage cost)"
  gcloud pubsub subscriptions update "$SUBSCRIPTION" \
    --retain-acked-messages --message-retention-duration=7d >/dev/null
  if [[ -z "$TOPIC_RETENTION" ]]; then
    # Without topic retention, only messages acked AFTER this moment can be replayed.
    echo "   The subscription only keeps messages acked from now on ($(utc_now))."
    echo "   Re-run this script in $((MINUTES + 1)) minutes; an earlier seek would replay nothing."
    exit 0
  fi
  echo "   Topic retention ($TOPIC_RETENTION) already covers replay of older messages."
  echo "   (Subscription-level retention only holds messages acked from now on.)"
fi

# ------------------------------------------------------------------ 2. window
T0_EPOCH="$(date -u +%s)"
SEEK_TIME="$(date -u -d "@$((T0_EPOCH - MINUTES * 60))" +%Y-%m-%dT%H:%M:%SZ)"
WIN_END="$(date -u -d "@$((T0_EPOCH - SETTLE_MIN * 60))" +%Y-%m-%dT%H:%M:%SZ)"
WIN_START="$SEEK_TIME"
echo "== Window (publish_ts): $WIN_START .. $WIN_END   seek to: $SEEK_TIME"

# ts filter = partition pruning (cheap); the 2-day bound matches the dedup view.
WHERE="publish_ts >= TIMESTAMP('$WIN_START') AND publish_ts < TIMESTAMP('$WIN_END')
       AND ts > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 DAY)"

count_all() {   # prints "raw distinct dedup"
  bq_scalar "
    SELECT FORMAT('%d %d %d', raw, ids, dd) FROM
      (SELECT COUNT(*) AS raw, COUNT(DISTINCT event_id) AS ids
         FROM \`$PROJECT_ID.$BQ_DATASET.silver_edits\` WHERE $WHERE),
      (SELECT COUNT(*) AS dd
         FROM \`$PROJECT_ID.$BQ_DATASET.silver_edits_dedup\` WHERE $WHERE)"
}

# ------------------------------------------------------------------ 3. before
read -r RAW_B IDS_B DD_B <<<"$(count_all)"
echo "   BEFORE: raw=$RAW_B distinct_ids=$IDS_B dedup=$DD_B"
if (( RAW_B == 0 )); then
  echo "No rows with publish_ts in the window. Is the pipeline running and is the processor" >&2
  echo "new enough to write publish_ts (bash infra/deploy.sh processor)?" >&2
  exit 1
fi

# ------------------------------------------------------------------ 4. seek
echo "== Seeking $SUBSCRIPTION to $SEEK_TIME (takes effect within ~1 min)"
SEEK_AT="$(date -u +%s)"
gcloud pubsub subscriptions seek "$SUBSCRIPTION" --time="$SEEK_TIME"

# ------------------------------------------------------------------ 5. wait and re-count
RAW_A="$RAW_B"; IDS_A="$IDS_B"; DD_A="$DD_B"; stable=0
while (( $(date -u +%s) - SEEK_AT < WAIT_SECONDS )); do
  sleep "$POLL"
  prev="$RAW_A"
  read -r RAW_A IDS_A DD_A <<<"$(count_all)"
  backlog="$(sub_metric num_undelivered_messages "$SUBSCRIPTION" | cut -d' ' -f1)"
  printf '   +%4ss  raw=%-7s dedup=%-7s backlog(metric, lags ~2 min)=%s\n' \
    "$(( $(date -u +%s) - SEEK_AT ))" "$RAW_A" "$DD_A" "$backlog"
  # Done when raw grew and then did not change for two polls in a row.
  if (( RAW_A > RAW_B && RAW_A == prev )); then
    stable=$((stable + 1)); (( stable >= 2 )) && break
  else
    stable=0
  fi
done
ELAPSED=$(( $(date -u +%s) - SEEK_AT ))

# ------------------------------------------------------------------ 6. result table
echo
echo "Replay of $MINUTES min  |  window $WIN_START .. $WIN_END (publish time)  |  ${ELAPSED}s after seek"
printf '+-------------------------------------+----------+----------+----------+\n'
printf '| %-35s | %8s | %8s | %8s |\n' "count for the window" "BEFORE" "AFTER" "DELTA"
printf '+-------------------------------------+----------+----------+----------+\n'
printf '| %-35s | %8d | %8d | %+8d |\n' "silver_edits rows (raw)"           "$RAW_B" "$RAW_A" $((RAW_A - RAW_B))
printf '| %-35s | %8d | %8d | %+8d |\n' "silver_edits distinct event_id"    "$IDS_B" "$IDS_A" $((IDS_A - IDS_B))
printf '| %-35s | %8d | %8d | %+8d |\n' "silver_edits_dedup rows"           "$DD_B"  "$DD_A"  $((DD_A - DD_B))
printf '+-------------------------------------+----------+----------+----------+\n'

if (( RAW_A > RAW_B && DD_A == DD_B )); then
  echo "PASS: replay re-delivered $((RAW_A - RAW_B)) rows; deduplicated count unchanged (idempotent)."
elif (( RAW_A == RAW_B )); then
  echo "NO REPLAY SEEN: raw count did not grow. Check that wiki-processor is running, that"
  echo "the seek happened (Pub/Sub metrics), or re-run with a larger WAIT_SECONDS."
  exit 2
else
  echo "CHECK: dedup count changed by $((DD_A - DD_B)). Usually late rows that were still in"
  echo "flight at T0; re-run with SETTLE_MIN=4 to leave more margin."
  exit 3
fi
