# ADR 0008: Dead-letter topic and per-row nack for failed writes

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

The processor writes batches of up to 500 rows to BigQuery. Writes can fail in two ways:

1. **One bad row**: for example a value that does not fit the schema. This will fail again on
   every retry ("poison message").
2. **The whole request fails**: BigQuery outage, quota error, network problem, missing
   permission. This is usually temporary.

Without care, both cases go wrong:
- If one bad row fails the whole batch and the batch is nacked, 499 healthy messages are retried
  with it, again and again.
- If a poison message is nacked forever, it is redelivered forever and wastes work.
- If failures are simply acked, data is lost silently.

## Decision

**Per-row outcome in the processor** (`processor/processor.py`):
- Insert with `skip_invalid_rows=True`, so BigQuery stores the valid rows and returns errors only
  for the bad ones.
- Map each error back to its Pub/Sub message (bronze and silver positions are tracked).
- **Ack** every message whose rows were stored; **nack** only the failed ones. If the whole
  request raises an exception, nack the whole batch.
- A message that is not valid JSON is **acked and counted as skipped**, because it can never
  succeed.

**Dead-letter policy on the subscription** (`infra/setup.sh`):
- `--dead-letter-topic=wiki-edits-dlq --max-delivery-attempts=15`;
- retry backoff `--min-retry-delay=10s --max-retry-delay=600s`;
- an inspect subscription `wiki-edits-dlq-inspect` (7-day retention) to look at dead letters and
  republish them to `wiki-edits` once the cause is fixed;
- the Pub/Sub service agent gets Publisher on the DLQ topic and Subscriber on the source
  subscription, which dead-lettering requires [1].

Why 15 attempts: with backoff doubling from 10 s up to the 10-minute cap, 15 attempts span
roughly 1.5 to 2 hours. A temporary BigQuery problem shorter than that heals itself without
moving healthy messages to the DLQ, while a true poison message still leaves the main path
within a bounded time. (Pub/Sub's default is 5 attempts, allowed range 5 to 100 [1].)

## Consequences

Positive:
- **One bad row never blocks or slows the rest.** Healthy messages are acked in the same flush.
- **No silent data loss.** Every message ends in BigQuery, in the DLQ (kept 7 days), or is
  explicitly counted as malformed and logged.
- **Bounded retries.** Poison messages stop after 15 attempts instead of looping forever.
- Combined with ack-after-write, the processor can crash at any point without losing data
  (at-least-once). Duplicates from retries are handled by dedup on read
  ([ADR 0005](0005-legacy-streaming-insert-with-view-level-dedup.md)).
- The `/health` endpoint exposes `failed_batches` and `failed_rows` counters.

Negative / trade-offs:
- **A long outage moves healthy data to the DLQ.** If BigQuery is down for more than about two
  hours, good messages reach 15 attempts and are dead-lettered. They must be republished by hand.
- **Alerting is a separate step.** `scripts/ops/setup_monitoring.sh` creates Cloud Monitoring
  alerts on dead-lettered messages and on `oldest_unacked_message_age` [2]; until it has been run with
  `NOTIFY_EMAIL` set, nobody is notified (without it, incidents appear only in the console).
- **Delivery attempts are approximate** in Pub/Sub, and they reset after a seek [1], [3].
- If bronze succeeds but silver fails for the same message, the message is nacked and bronze is
  written again on retry. Bronze then holds a duplicate, which the `event_id` dedup absorbs.
- Malformed JSON is dropped (acked) rather than dead-lettered, so it is visible only in logs and
  in the `skipped` counter. This is a deliberate choice for messages that can never succeed.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Nack the whole batch on any error** | One poison row would make all 500 messages retry and eventually all go to the DLQ. |
| **Ack everything, log errors** | Simple, but loses data silently during an outage. Breaks at-least-once. |
| **Retry forever, no DLQ** | A poison message would be redelivered forever and hide real progress. |
| **Quarantine table in BigQuery** written by the processor | Keeps bad rows queryable, but cannot help when BigQuery itself is the problem. The DLQ topic works even during a BigQuery outage. A BigQuery subscription on the DLQ topic could add this later. |
| **Lower attempt count** (default 5) | With backoff, 5 attempts last only a few minutes, so a short BigQuery incident would dead-letter healthy data. |

## References

1. Google Cloud, "Handling message failures" (dead-letter topics, retry policy). https://docs.cloud.google.com/pubsub/docs/handling-failures
2. Google Cloud, "Monitor Pub/Sub." https://docs.cloud.google.com/pubsub/docs/monitoring
3. Google Cloud, "Replay and purge messages with seek." https://docs.cloud.google.com/pubsub/docs/replay-overview
4. Google Cloud, "Streaming data into BigQuery" (`skipInvalidRows`, per-row errors). https://docs.cloud.google.com/bigquery/docs/streaming-data-into-bigquery
