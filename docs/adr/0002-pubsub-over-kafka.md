# ADR 0002: Pub/Sub as the event log instead of Kafka or Confluent

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

Between the producer and the processor we need a durable buffer that:

- decouples reading the source from writing to BigQuery, so a slow or broken processor never
  loses events;
- keeps messages long enough to **replay** them (the Kappa design in
  [ADR 0001](0001-kappa-over-lambda.md) depends on this);
- needs no cluster administration, because the team is two students with limited time;
- costs little at about 15 messages per second (about 56 GiB of raw JSON per month).

Apache Kafka is the reference implementation of a replayable log [1], [2], and it is what the
Kappa architecture was originally described with [3].

## Decision

Use **Google Cloud Pub/Sub**:

- topic `wiki-edits` with **7-day message retention**, so a subscription can be seeked back in
  time [4];
- one pull subscription `wiki-edits-processor`, ack deadline 60 s;
- a dead-letter topic `wiki-edits-dlq` ([ADR 0008](0008-dead-letter-topic-and-per-row-nack.md));
- IAM per resource: the producer may only publish to the topic, the processor may only
  subscribe to its subscription.

## Consequences

Positive:
- Fully serverless: no brokers, no partitions to size, no ZooKeeper/KRaft, no disk to watch.
  It scales from zero to far beyond our load without changes.
- Pay per use. At the current volume, throughput is about $4 per month and 7-day retention
  about $3.50 per month at list price [5].
- Built-in features we use directly: dead-letter topics, retry backoff, seek to a timestamp,
  per-message ack/nack, IAM on topics and subscriptions.
- The local stack works too: `docker-compose.yml` runs the Pub/Sub emulator.

Negative / trade-offs:
- **At-least-once delivery.** Duplicates are possible, so downstream must deduplicate
  ([ADR 0005](0005-legacy-streaming-insert-with-view-level-dedup.md)). Pub/Sub does offer
  exactly-once delivery for pull subscriptions, but only within one region, with higher latency,
  and it would not make the BigQuery write exactly-once [6]. We did not enable it.
- **No ordering by default.** We do not need it: every edit carries its own event time, and
  the gold views aggregate by event time.
- **No offset-based consumer model.** Kafka consumers can re-read any offset at any time;
  Pub/Sub replay is per subscription by time or snapshot. For our needs this is enough.
- **Vendor lock-in.** The producer and processor use the Pub/Sub client library. Moving to Kafka
  would mean rewriting the `Sink` class in the producer and the source loop in the processor
  (a small, well-contained change).
- Cost is linear in data. At 100 times the volume, Pub/Sub throughput plus retention would be
  several hundred dollars per month, so a reserved-capacity product might become cheaper.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Self-managed Kafka** (VMs or GKE) | A production setup needs at least three brokers running all the time, plus patching, disk sizing and monitoring. Far too much operations work and fixed cost for 15 messages per second. |
| **Confluent Cloud** or **Google Managed Service for Apache Kafka** | No brokers to manage, but billed by provisioned cluster capacity per hour regardless of traffic, plus a separate account or setup. Adds Kafka client configuration (bootstrap servers, auth) for no feature we need. Worth considering only at much higher, steady volume or if Kafka-specific tools (Kafka Streams, Connect) were required. |
| **No buffer** (producer writes straight to BigQuery) | Simplest, but any BigQuery error or processor restart would lose events or stall the SSE reader. No replay. Breaks the Kappa design. |
| **Pub/Sub Lite** | Cheaper reserved-capacity variant, but Google has deprecated it. Not a safe choice for new work. |

## References

1. J. Kreps, N. Narkhede, J. Rao, "Kafka: A distributed messaging system for log processing," NetDB 2011.
2. J. Kreps, "The Log: What every software engineer should know about real-time data's unifying abstraction," LinkedIn Engineering, 2013.
3. J. Kreps, "Questioning the Lambda Architecture," O'Reilly Radar, 2014.
4. Google Cloud, "Replay and purge messages with seek." https://docs.cloud.google.com/pubsub/docs/replay-overview
5. Google Cloud, "Pub/Sub pricing." https://cloud.google.com/pubsub/pricing
6. Google Cloud, "Exactly-once delivery." https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery
