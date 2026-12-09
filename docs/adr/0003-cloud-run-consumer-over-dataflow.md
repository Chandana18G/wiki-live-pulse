# ADR 0003: Custom Cloud Run consumer instead of Dataflow

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

Something must read messages from the subscription `wiki-edits-processor` and write them to
BigQuery. The work per message is small and stateless: parse JSON, build one raw bronze row and
one typed silver row (drop user names, compute `bytes_changed`), write in batches.

All aggregation (edits per minute, bot share, top pages, z-score spikes) is done later in
BigQuery SQL views on event time. So the consumer needs no windows, watermarks, triggers or
shared state.

Google's standard tool for streaming pipelines is **Dataflow** (Apache Beam), built on the
Dataflow model of event time, windowing and watermarks [1].

## Decision

Write a **small Python consumer** (`processor/processor.py`) and run it as a **Cloud Run
service** in the same container style as the producer:

- StreamingPull subscriber with flow control (at most 1,000 outstanding messages);
- batches of 500 rows or every 2 seconds, whichever comes first;
- writes bronze and silver with `insert_rows_json`, then acks each message only after its rows
  were stored, and nacks only the messages whose rows failed
  ([ADR 0008](0008-dead-letter-topic-and-per-row-nack.md));
- keeps no state, so more instances could run side by side.

The deployment settings (always-on, no CPU throttling) are covered in
[ADR 0006](0006-always-on-cloud-run-workers.md).

## Consequences

Positive:
- **Cost.** One 1 vCPU / 0.5 GiB always-on Cloud Run instance costs about $60 per month at
  Frankfurt list price [2]. A Dataflow streaming job keeps at least one worker VM running all the
  time and Streaming Engine adds data-processing charges on top, so small streaming jobs are
  dominated by this fixed floor [3]. At 15 messages per second we would pay for capacity we never
  use.
- **Simplicity and testability.** About 200 lines of plain Python. `transform.py` is pure
  functions with unit tests (`tests/test_transform.py`, `tests/test_processor.py`), and the
  processor runs locally with `SOURCE_FILE=... DRY_RUN=1`. No Beam SDK or runner to learn.
- Same build and deploy path as the other two services (Cloud Build -> Artifact Registry ->
  Cloud Run).

Negative / trade-offs:
- **We own the reliability code**: batching, ack/nack, flow control, graceful shutdown on
  SIGTERM. Dataflow would give these for free, with exactly-once processing inside the pipeline
  [4].
- **No autoscaling today.** The service is pinned to one instance. Scaling out means changing
  `--max-instances` by hand. A Cloud Run **worker pool** (no fake HTTP port, optional
  backlog-based autoscaling) is Google's newer home for pull consumers and would be the next
  step [5].
- **No in-stream windowing.** If we ever needed stateful logic in the stream (sessionisation,
  late-data triggers), moving to Dataflow would be the right path. Today that logic lives in SQL.
- A `/health` HTTP endpoint exists only because a Cloud Run *service* needs a port.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **Dataflow** (Beam pipeline or the Google-provided Pub/Sub-to-BigQuery template) | Best fit for stateful, windowed, high-volume streams. For a stateless map step at 15 msg/s it adds a fixed always-on worker cost and a new framework. At-least-once mode with `STORAGE_API_AT_LEAST_ONCE` would be the scale-up path [4]. |
| **Pub/Sub BigQuery subscription** (Pub/Sub writes straight into a table) | Zero code and very cheap (about $3 per month at our volume). But it only writes the message as is: no typed silver row, no removal of user names. It would replace bronze, not the processor. A good future improvement for bronze. |
| **Push subscription to a request-based Cloud Run service** (scale to zero) | Pays only while requests are handled, but at a constant 15 msg/s the service would almost never be idle, and one HTTP request per message makes batching harder. |
| **Cloud Functions** triggered by Pub/Sub | One invocation per message, no batching of BigQuery writes, more inserts and more cost. |

## References

1. T. Akidau et al., "The Dataflow Model," *Proc. VLDB Endow.*, vol. 8, no. 12, 2015, doi: 10.14778/2824032.2824076.
2. Google Cloud, "Cloud Run pricing." https://cloud.google.com/run/pricing
3. Google Cloud, "Managing costs for Dataflow batch and streaming data processing." https://cloud.google.com/blog/products/data-analytics/managing-costs-for-dataflow-batch-and-streaming-data-processing
4. Google Cloud, "Dataflow streaming modes." https://docs.cloud.google.com/dataflow/docs/guides/streaming-modes
5. Google Cloud, "Deploy worker pools." https://docs.cloud.google.com/run/docs/deploy-worker-pools
