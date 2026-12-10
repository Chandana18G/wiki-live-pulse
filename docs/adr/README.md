# Architecture Decision Records

Each file records one important design decision of Wikipedia Live Pulse in the format proposed
by Michael Nygard ("Documenting Architecture Decisions", 2011,
https://cognitect.com/blog/2011/11/15/documenting-architecture-decisions): **Title, Status,
Context, Decision, Consequences**, plus **Alternatives considered** and references.

The architecture overview and diagrams are in [`../architecture/`](../architecture/README.md).

**Note on rates.** The ADRs were written with a planned rate of about 15 events/s (about 1.3 million
edits/day), which is also the basis of the cost model. On 9 December 2026 we measured 20.8 events/s
(about 1.8 million/day). The decisions do not change; the data-dependent costs rise by about USD 6/month.

| No. | Decision | Status |
|---|---|---|
| [0001](0001-kappa-over-lambda.md) | Kappa architecture instead of Lambda | Accepted |
| [0002](0002-pubsub-over-kafka.md) | Pub/Sub as the event log instead of Kafka or Confluent | Accepted |
| [0003](0003-cloud-run-consumer-over-dataflow.md) | Custom Cloud Run consumer instead of Dataflow | Accepted |
| [0004](0004-bigquery-medallion-over-gcs-lake.md) | BigQuery medallion layers (bronze / silver / gold) instead of a GCS data lake | Accepted |
| [0005](0005-legacy-streaming-insert-with-view-level-dedup.md) | Legacy streaming inserts with insertId and view-level dedup, not Storage Write API exactly-once | Accepted (revisit) |
| [0006](0006-always-on-cloud-run-workers.md) | Always-on Cloud Run workers (no CPU throttling, min = max = 1); dashboard scales to zero | Accepted |
| [0007](0007-dataproc-serverless-for-history.md) | PySpark on Dataproc Serverless for history tables, scheduled SQL as fallback | Accepted |
| [0008](0008-dead-letter-topic-and-per-row-nack.md) | Dead-letter topic and per-row nack for failed writes | Accepted |

## Notes on the numbers

Cost figures are approximate monthly list prices for region `europe-west3` (Frankfurt) as
checked in December 2026, for the current load of about 15 edits per second (about 39 million
events and 56 GiB of raw JSON per month). They come from the Google Cloud pricing pages cited in
each ADR. Free tiers and discounts change; check your own billing before quoting them.

## Adding a new ADR

1. Copy the structure of an existing file and use the next number (`0009-short-title.md`).
2. Start with Status "Proposed"; change it to "Accepted" once the team agrees.
3. Never rewrite an accepted ADR to change the decision. Write a new one and set the old one to
   "Superseded by ADR 00xx".
