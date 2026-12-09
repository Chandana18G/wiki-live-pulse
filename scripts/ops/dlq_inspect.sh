#!/usr/bin/env bash
# Look inside the dead-letter queue without removing anything.
#
# WHAT IT PROVES
#   Poison messages are not retried forever and not silently dropped: after 15 failed
#   deliveries Pub/Sub moves them from wiki-edits-processor to the topic wiki-edits-dlq,
#   where they wait (7 days) in the subscription wiki-edits-dlq-inspect. This script shows
#   them with the attributes Pub/Sub adds (source subscription, delivery attempts) and the
#   start of the payload, so the cause can be diagnosed. An empty result is also evidence:
#   "0 dead letters" = every message was eventually written.
#
# HOW IT WORKS
#   gcloud pubsub subscriptions pull wiki-edits-dlq-inspect --limit=N (no --auto-ack by
#   default): the messages are NOT acknowledged, so they become visible again after the
#   ack deadline (default 10 s) and stay in the DLQ. ACK=1 acknowledges (= deletes) the
#   pulled messages - only do that after they were fixed or republished.
#   Republish one after fixing the cause:
#     gcloud pubsub topics publish wiki-edits --message='<original JSON>'
#
# DURATION   a few seconds.  Cost: free.
# SCREENSHOT for the report
#   - the terminal output (either the listed dead letters or "DLQ is empty")
#   - optional: Pub/Sub > Subscriptions > wiki-edits-processor > "Dead lettering" tab
#
# Usage (Cloud Shell, repo root):
#   bash scripts/ops/dlq_inspect.sh          # peek at up to 10 messages
#   bash scripts/ops/dlq_inspect.sh 25       # up to 25
#   ACK=1 bash scripts/ops/dlq_inspect.sh    # pull AND acknowledge (removes them)
set -euo pipefail
# shellcheck source=scripts/ops/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
need gcloud python3

LIMIT="${1:-${LIMIT:-10}}"
ACK="${ACK:-0}"
PREVIEW="${PREVIEW:-300}"   # characters of the payload to show

if ! [[ "$LIMIT" =~ ^[0-9]+$ ]] || (( LIMIT < 1 )); then
  echo "Limit must be a whole number >= 1 (got '$LIMIT')" >&2
  exit 1
fi

ACK_FLAG=()
if [[ "$ACK" == "1" ]]; then
  ACK_FLAG=(--auto-ack)
  echo "== ACK=1: pulled messages WILL be acknowledged and removed from $DLQ_SUB"
fi
echo "== Project: $PROJECT_ID   Subscription: $DLQ_SUB   Limit: $LIMIT   Ack: $ACK"
if ! gcloud pubsub subscriptions describe "$DLQ_SUB" >/dev/null; then
  echo "Subscription $DLQ_SUB not found. Create it with: bash infra/setup.sh" >&2
  exit 1
fi

# Backlog from Cloud Monitoring (lags a few minutes) - gives a total, not just this pull.
read -r BACKLOG BACKLOG_AT <<<"$(sub_metric num_undelivered_messages "$DLQ_SUB")"
echo "   messages waiting in the DLQ (Cloud Monitoring, at ${BACKLOG_AT}): $BACKLOG"
read -r DEAD DEAD_AT <<<"$(sub_metric dead_letter_message_count "$SUBSCRIPTION")"
echo "   last dead-letter count on $SUBSCRIPTION (at ${DEAD_AT}): $DEAD"
echo

PULLED="$(gcloud pubsub subscriptions pull "$DLQ_SUB" --limit="$LIMIT" "${ACK_FLAG[@]}" --format=json)"
python3 -c '
import base64, json, sys
preview = int(sys.argv[1])
body = sys.stdin.read().strip()
items = json.loads(body) if body else []
if not items:
    print("DLQ is empty: no dead-lettered messages to show.")
    sys.exit(0)
for i, it in enumerate(items, 1):
    m = it.get("message", {})
    raw = base64.b64decode(m.get("data", "") or b"")
    text = raw.decode("utf-8", errors="replace")
    print("-" * 78)
    print("#%d  message_id=%s  publish_time=%s  delivery_attempt=%s"
          % (i, m.get("messageId"), m.get("publishTime"), it.get("deliveryAttempt", "-")))
    for k, v in sorted((m.get("attributes") or {}).items()):
        print("    attr %-45s %s" % (k, v))
    print("    data (%d bytes): %s%s" % (len(raw), text[:preview].replace("\n", " "),
                                        " ..." if len(text) > preview else ""))
print("-" * 78)
print("%d message(s) shown." % len(items))
' "$PREVIEW" <<<"$PULLED"

if [[ "$ACK" != "1" ]]; then
  echo "Not acknowledged: the messages stay in $DLQ_SUB (visible again after the ack deadline)."
fi
