# ADR 0005: Legacy streaming inserts with insertId and view-level dedup, not Storage Write API exactly-once

- **Status:** Accepted (revisit: see "Future" below)
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

Pub/Sub delivers **at least once** ([ADR 0002](0002-pubsub-over-kafka.md)). A message is
redelivered if the processor crashes after writing to BigQuery but before acking, if the ack
deadline expires, or after a nack. So the same edit can reach BigQuery more than once, and every
duplicate would inflate the edit counts and could fake a spike.

BigQuery offers two streaming write paths [1], [2]:

- **Legacy streaming inserts** (`tabledata.insertAll`, `insert_rows_json` in Python). Each row
  can carry an `insertId`; BigQuery drops a repeat of the same id on a *best-effort* basis for
  about one minute. Google says this "shouldn't be relied upon" to guarantee no duplicates [1].
- **Storage Write API** (gRPC). The default stream is at-least-once. **Exactly-once** needs an
  application-created committed stream and client-managed offsets [2]. In Python this means
  protocol buffers or Arrow, offset bookkeeping per stream, and reconnect handling; Google's
  committed-stream samples are in Java, Node.js and Rust, not Python.

## Decision

1. Write with **`insert_rows_json`**, using the Wikimedia event id as `row_ids` (insertId) for
   both bronze and silver. This removes most quick redeliveries for free.
2. **Make reads idempotent.** The view `silver_edits_dedup` keeps one row per `event_id`:
   `ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingest_ts) = 1`. Every gold view reads this
   view, and the history job applies the same rule in PySpark (and `sql/03_history.sql` in SQL).
3. Accept that `silver_edits` itself may contain duplicates. The guarantee is stated as
   **at-least-once storage, exactly-once results**.

## Consequences

Positive:
- **Correct numbers** whatever the cause or delay of a duplicate, including a deliberate replay
  with Pub/Sub seek, which makes replay safe ([ADR 0001](0001-kappa-over-lambda.md)).
- **Simple code.** `insert_rows_json` takes Python dicts. `skip_invalid_rows=True` returns
  per-row errors, which enables the per-row nack in
  [ADR 0008](0008-dead-letter-topic-and-per-row-nack.md).
- Works the same with several processor instances, because dedup does not depend on which
  writer stored a row.

Negative / trade-offs:
- **Cost.** Legacy streaming is billed at $0.013 per 200 MiB in Frankfurt with a 1 KB minimum per
  row. At our volume that is about $6 per month, against $0 for the Storage Write API, which has
  2 TiB per month free [3]. At 100 times the volume the difference grows to about $600 per month.
- **Query cost and latency.** The dedup window runs on every dashboard query. The view limits it
  to the last 2 days of partitions, so it stays small, but it is repeated work.
- **Storage.** Duplicates are stored and paid for (a small fraction of rows).
- Google now recommends the Storage Write API for new projects, with higher throughput
  limits [1]. We are on the older path.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Storage Write API, committed stream with offsets (exactly-once write)** | Exactly-once only covers the write. Pub/Sub can still redeliver a message after a crash, and the processor would need to map Pub/Sub messages to stream offsets durably to avoid a second append. Estimated 1 to 2 days of work in Python without an official sample. Too risky for the time available, and dedup on read is still needed for replays. |
| **Storage Write API, default stream (at-least-once)** | The best next step: same semantics as today, cheaper (free at our volume), higher quota. Needs proto or Arrow schemas and about half a day of work and testing. Planned as future work. |
| **Pub/Sub exactly-once delivery** | Same-region pull only, higher latency, and does not make the BigQuery write exactly-once [4]. |
| **Scheduled `MERGE` into a deduplicated silver table** | Physically removes duplicates, but adds a scheduled job, delays freshness to the schedule interval, and costs a full partition scan per run. |

## Future

Move the processor to the Storage Write API default stream and keep the dedup view. Check the
duplicate rate first with
`SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM wiki.silver_edits WHERE ts > ...`.

## References

1. Google Cloud, "Streaming data into BigQuery" (legacy streaming API). https://docs.cloud.google.com/bigquery/docs/streaming-data-into-bigquery
2. Google Cloud, "Introduction to the BigQuery Storage Write API." https://docs.cloud.google.com/bigquery/docs/write-api
3. Google Cloud, "BigQuery pricing." https://cloud.google.com/bigquery/pricing
4. Google Cloud, "Exactly-once delivery" (Pub/Sub). https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery
5. M. Kleppmann, *Designing Data-Intensive Applications*, O'Reilly, 2017 (chapter 11 on idempotence and exactly-once in stream processing).
