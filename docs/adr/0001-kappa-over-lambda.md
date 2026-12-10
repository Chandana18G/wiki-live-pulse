# ADR 0001: Kappa architecture instead of Lambda

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana

## Context

The project answers "how is Wikipedia being edited right now?". The source, Wikimedia
EventStreams, is itself a stream of immutable events (about 15 edits per second, roughly
1.3 million per day). The dashboard needs data that is seconds old, not hours old.

Two classic patterns exist for this kind of system:

- **Lambda** (Marz [1], [2]): a batch layer recomputes accurate views from all raw data, and a
  separate speed layer covers the most recent data. Results are merged at query time.
- **Kappa** (Kreps [3]): there is only one processing path, the stream. To reprocess, you replay
  the retained log through the same code.

The project is built by one developer in a few weeks, so the number of code paths matters.

## Decision

Use a **Kappa architecture**. Every event flows along one path:
producer -> Pub/Sub -> processor -> BigQuery bronze/silver -> gold views.

Reprocessing does not need a second pipeline. There are two ways to replay:

1. **Pub/Sub seek.** The topic keeps messages for 7 days, so a subscription can be seeked
   back to a timestamp and the same processor runs again [4].
2. **Rebuild from bronze.** `bronze_events` keeps the raw JSON for 30 days, so silver can be
   rebuilt with SQL.

The PySpark history job ([ADR 0007](0007-dataproc-serverless-for-history.md)) is **not** a Lambda
batch layer. It reads the already-processed silver table and builds *different* tables
(hourly history, per-wiki daily totals). It never recomputes the live views from raw data.

## Consequences

Positive:
- One transformation (`processor/transform.py`) defines what an edit is. There is no risk of the
  batch and speed logic drifting apart, which is Kreps's main criticism of Lambda [3].
- Fewer moving parts to deploy, test and pay for.
- Duplicates and replays are safe because all reads deduplicate by `event_id`
  ([ADR 0005](0005-legacy-streaming-insert-with-view-level-dedup.md)), so a replay is idempotent.

Negative / trade-offs:
- Replay is limited by retention: 7 days in Pub/Sub, 30 days in bronze. Older data can only be
  recomputed from silver. Longer retention costs money: Pub/Sub retention is about
  $0.27 per GiB-month [5], about $3.50 per month at the current volume.
- Correctness depends on the streaming path being correct. There is no slow, "true" batch
  result to compare against, so data-quality checks have to be done on silver directly.
- A large replay goes through the same streaming insert path, which is billed per row
  (see ADR 0005). A replay of millions of messages should be planned, not done casually.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Lambda** (speed layer + daily Spark batch recomputing gold) | Two code paths with the same logic. Events are immutable and BigQuery can recompute from bronze, so the batch layer adds cost and drift risk without better accuracy. |
| **Pure warehouse, micro-batch loads** (producer writes files to GCS, scheduled load jobs every 5 to 15 minutes) | Batch loads into BigQuery are free [6], which would save about $6 per month of streaming-insert cost (about 5% of the bill). But freshness becomes minutes to hours, which breaks the "live" requirement. |

## References

1. N. Marz, "How to beat the CAP theorem," 2011. http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html
2. N. Marz and J. Warren, *Big Data: Principles and Best Practices of Scalable Real-Time Data Systems*, Manning, 2015.
3. J. Kreps, "Questioning the Lambda Architecture," O'Reilly Radar, 2014. https://www.oreilly.com/radar/questioning-the-lambda-architecture/
4. Google Cloud, "Replay and purge messages with seek." https://docs.cloud.google.com/pubsub/docs/replay-overview
5. Google Cloud, "Pub/Sub pricing." https://cloud.google.com/pubsub/pricing
6. Google Cloud, "BigQuery pricing." https://cloud.google.com/bigquery/pricing
