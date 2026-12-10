# Wikipedia Live Pulse: Real-Time Analytics of Wikipedia Edits on Google Cloud

**Course:** Cloud Computing and Data Architectures
**Team:** Chandana, Dinesh
**Repository:** https://github.com/Chandana18G/wiki-live-pulse
**Date:** December 2026

> Note on numbers. All measured values come from the deployed system and were queried on 9 December 2026 (three follow-up queries over the same past windows on 10 December); some cover the 24 hours before the query. Cost figures are estimates at Google Cloud list prices and are labelled as such. The only billed amount is in Section 8.4.

---

## Abstract

*Authors: both*

Wikipedia is edited all the time, by people and by bots. Wikimedia publishes every change as a public event stream. We built **Wikipedia Live Pulse**, a cloud pipeline that turns this stream into a live dashboard. It answers three questions. How much is Wikipedia being edited right now? What share of the edits come from bots? When does edit activity suddenly spike?

The system follows the Kappa architecture with a medallion data model. A producer on Cloud Run reads the Wikimedia EventStreams feed and publishes each edit to Pub/Sub. A processor on Cloud Run writes a raw bronze row and a typed silver row per event to BigQuery, where SQL gold views compute edits per minute, bot share, top pages and z-score spikes for a Streamlit dashboard. A PySpark job on Dataproc Serverless builds the history tables. All services are Docker containers in `europe-west3`. The pipeline is at-least-once; correct counts come from acknowledging only after the write, a dead-letter topic and deduplication on the Wikipedia event id. We justify Kappa against Lambda, a pure warehouse and a data lake, estimate the cost at about USD 134 per month at list price (85% for two always-on workers) and discuss 10x and 100x load. Measured on the deployed system on 9–10 December 2026:

- **Throughput:** 1.8 million edits in 24 hours, 20.8 per second on average and 42 per second in the busiest minute.
- **Latency:** an edit reached the processor 0.49 s after Wikimedia registered it (median), 0.94 s at p95 and 1.14 s at p99. BigQuery batching and the insert add up to about 2 s more.
- **Correctness:** all nine data-quality checks passed and no message was dead-lettered. In normal operation only 21 duplicates arrived in 25 hours (about 0.001%); a 10-minute replay wrote 13,345 events a second time, and the deduplicated counts did not change.
- **Capacity:** after the processor had been paused for 10 minutes, one instance cleared the backlog in about 45 s while also handling the live stream: about 375 events/s on average and up to 1,392 in a single second, roughly 18× the mean live rate, at only about 20% CPU.
- **Cost:** the bill for 1–9 December was USD 6.49, all of it covered by education credits.

---

## 1. Introduction and goals

*Author: Chandana*

### 1.1 Motivation

Wikipedia and its sister projects receive many edits every second. Some come from people. Many come from bots that fix links, add structured data or revert vandalism [1], [2]. Earlier work has already used the public edit feeds to compare bot and human activity in real time [3]. We use the same kind of data, but our focus is the cloud data architecture behind such a monitor.

The edit stream is a good teaching case for cloud data engineering. It is public and free. It never stops. Its rate is high enough to need a real pipeline but low enough for a student budget. It also has the usual problems of streaming data: dropped connections, duplicate deliveries, test events and late arrivals.

### 1.2 Questions

The dashboard answers three questions. **Volume:** how many edits happen per minute, now and over the last 24 hours? **Bots versus humans:** what share of the edits comes from bots, per minute, hour and wiki? **Anomalies:** when does the edit rate rise far above its recent normal level?

### 1.3 Goals

We set the following goals for the system:

- **G1 Freshness.** A new edit should appear in BigQuery within seconds and on the dashboard within about one refresh interval (60 s).
- **G2 No data loss.** A crash of the processor or an outage of BigQuery must not lose edits.
- **G3 Correct counts.** Duplicate deliveries must not inflate the counts.
- **G4 Low cost.** The system must fit a small student budget and must be easy to switch off.
- **G5 Reproducible.** Every service runs in a Docker container, both locally and on Google Cloud, and the whole setup is scripted.
- **G6 Privacy.** User names must not reach the analysis tables.

---

## 2. Data source: Wikimedia EventStreams

*Author: Chandana*

### 2.1 The stream

Wikimedia EventStreams is a public HTTP service. It sends events as server-sent events (SSE) over a long-lived HTTP connection [4], [5]. We read the `recentchange` stream at `https://stream.wikimedia.org/v2/stream/recentchange`. It contains every recent change on all public Wikimedia wikis: Wikipedia in all languages, Wikidata, Wikimedia Commons and others. No API key is needed. Wikimedia asks clients to send a descriptive User-Agent header [6], and our producer does so.

Each SSE message has an `id:` line and a `data:` line. The data is one JSON event that follows the `mediawiki/recentchange` schema [7]. We use the event id (`meta.id`), event time (`meta.dt`), domain, type, wiki, page title and namespace, the bot and minor flags, the page length before and after, and the new revision id; the user name is kept in bronze only. Table A1 in Appendix A lists the fields.

The 50 real events in `data/sample/sample_events.jsonl` average about 1.4 KB of JSON each. The cost model in Section 8.4 uses a similar size.

### 2.2 Properties that shape the design

The Wikimedia documentation states four facts that shaped our producer [4]. Connections are closed after about 15 minutes, so a client must reconnect. A client can resume by sending the `Last-Event-ID` header with the last id it saw; the stream keeps roughly 7 to 31 days of history. Wikimedia injects test events with `meta.domain == "canary"`, which consumers should discard. There is no server-side filtering, so the client must filter itself. The documentation states no delivery guarantee, so we assume a reconnect may deliver an event twice; this is our own inference and one reason we deduplicate on `meta.id` (Section 7).

Our cost model was planned for about 15 edits per second. Over the 24 hours up to 9 December 2026, 10:48 UTC, the pipeline recorded 1,796,549 edits: a mean of 20.8 per second. The busiest minute had 2,521 edits (42 per second), at 23:07 UTC on 8 December.

## 3. Architecture choice and justification

*Author: Chandana*

### 3.1 Candidate architectures

We compared four common designs. **Lambda** (Marz [8], [9]) runs a batch layer that recomputes views over the full dataset and a speed layer for recent data, and merges both at query time. **Kappa** (Kreps [10]) keeps the input in a replayable log, as in Kafka [11], and uses one stream-processing path; to reprocess, the log is replayed through new code. In our design Pub/Sub with message retention plays the role of the log. A **pure data warehouse** loads files on a schedule; BigQuery batch loads are free [12], but data is only as fresh as the last load. A **data lake** keeps raw files in object storage and processes them with engines such as Spark [13]; lakehouse designs add transactional tables on top [14], [15]. A lake is cheap for very large, varied data but needs extra work for fast SQL and live views.

### 3.2 Comparison

Table 1 compares the four options for our workload: one append-only stream planned at about 15 events per second (20.8 measured, Section 8.3; about 39 million events and about 56 GiB of raw JSON per month, estimated), with a live dashboard as the main consumer. The cost values are estimates from the cost model in Section 8.4 at Frankfurt list prices [12], [16], [17].

**Table 1. Comparison of candidate architectures for Wikipedia Live Pulse (cost values are estimates).**

| Criterion | **Kappa (chosen)**: stream → Pub/Sub → BigQuery medallion | Lambda: speed layer + batch layer that recomputes gold | Pure warehouse: files → scheduled batch loads | Data lake: raw files in object storage + Spark |
|---|---|---|---|---|
| Freshness | Seconds | Seconds (speed layer); hours for batch views | Load interval (minutes to a day) | Minutes to hours; live views need extra work |
| Ingestion cost at 1x | About USD 6/month (legacy streaming inserts); USD 0 with the Storage Write API free tier | Same as Kappa, plus batch recompute | USD 0 (batch loads are free) | Low (object storage) |
| Compute cost at 1x | About USD 115/month (two always-on Cloud Run workers) | About USD 115 plus Spark for every recompute | One always-on producer that writes files, plus a scheduler | Producer plus Spark jobs |
| Code paths | One | Two with the same logic (risk of drift) | One | One or two |
| Reprocessing | Replay Pub/Sub (7 days) or rebuild silver/gold from bronze with SQL | Batch layer recomputes everything | Reload files | Re-run Spark on files |
| Scalability | Pub/Sub and BigQuery scale out; processor scales by instances | Same, plus the batch window | Load-job quotas | Very high |
| Fit for a live dashboard | **Best** | Over-engineered here | Fails "live" if the interval is above about 1 minute | Weak without a serving layer |

### 3.3 Why Kappa

We chose Kappa for four reasons.

1. **Performance.** The main product is a live view. Only the two streaming designs give second-level freshness. A pure batch warehouse would save about USD 6 per month of ingestion cost, about 5% of the estimated bill, but would add minutes to hours of delay.
2. **Simplicity and correctness.** Our events are immutable facts. There is nothing to "correct later" with a batch layer. Lambda would make us write and maintain two versions of the same logic. Kreps names this double maintenance as the main weakness of Lambda [10].
3. **Reprocessing is still possible.** Pub/Sub keeps messages on our topic for 7 days and supports seek to a timestamp [18]. Bronze keeps every raw event for 30 days. So we can replay through the same code path, which is exactly the Kappa recipe.
4. **Cost.** At our volume, compute is a fixed cost and the data services are cheap. A second batch path would add cost without adding accuracy.

**Is the PySpark job a Lambda batch layer?** No. The job reads the silver table, which the stream path has already produced. It builds *different* tables (hourly history and per-wiki daily totals). It never recomputes or overwrites the live gold views. There is still only one processing path from raw events to silver.

### 3.4 Why a warehouse with medallion layers, and not a separate lake

The medallion pattern organises data in bronze (raw), silver (cleaned) and gold (business aggregates) layers [19]. It comes from the lakehouse world [14], [15]; we apply it inside BigQuery instead of on Parquet or Delta files, for three reasons. **Cost:** at about 56 GiB of raw JSON per month, BigQuery storage costs about USD 1.3 per month (estimate) [12], so a separate lake in Cloud Storage would save nothing meaningful; bronze already acts as our lake layer and keeps the full raw JSON. **Performance and scalability:** BigQuery stores data in columns, runs SQL over large tables in seconds and separates storage from compute without a cluster to size [20], [21]; partitioning and clustering cut the bytes each query reads [22], [23]. **Simplicity:** gold is a set of SQL views, and spike detection lives in SQL, so the processor stays stateless.

### 3.5 Why serverless services

We picked services that match the NIST characteristics of on-demand self-service, rapid elasticity and measured service [24]. Cloud Run runs our own containers as a fully managed service, the result of Google's path from Borg to Kubernetes [25], [26]; Pub/Sub and BigQuery are fully managed; Dataproc Serverless runs Spark without a cluster and charges only while it runs [27]. We also considered **Dataflow**, which implements the Dataflow Model with windows and watermarks [28]. Our per-event work is stateless and all windowing happens in SQL, so a streaming Dataflow job would add a second set of always-running workers without a clear benefit at about 20 events per second. It remains the scale-up path; its at-least-once mode suits sinks with downstream deduplication like ours [29]. For the same reason we did not use the optional platforms Confluent Kafka or Databricks: Pub/Sub already gives a replayable log without brokers or partitions to manage, and BigQuery with Dataproc Serverless covers SQL and Spark, so either would add a second account, bill and set of operations without a benefit at our volume.

## 4. System design

*Author: Chandana*

### 4.1 Overview

Figure 1 shows the architecture. Data flows from left to right through five stages: source, ingestion, messaging, processing and storage, and presentation. A batch job reads from silver and writes two history tables.

![Architecture](../architecture/architecture.png)

**Figure 1. Architecture of Wikipedia Live Pulse on Google Cloud (region `europe-west3`).** The producer normally runs as one instance, because a second one would publish every event twice; a brief overlap during a redeploy only creates duplicates that the `event_id` dedup removes. C4 diagrams and eight architecture decision records are in the repository (`docs/architecture/`, `docs/adr/`).

### 4.2 Design principles

- **One processing path.** All data enters through the stream; there is no second ingestion route.
- **Decoupling through a log.** If the processor stops, messages wait in Pub/Sub; if BigQuery is slow, the producer is not affected.
- **Stateless workers.** All aggregation, including spike detection, happens in BigQuery.
- **Event time, not processing time.** Gold views group by `ts`, the time of the edit; processing time is stored separately to measure delay [28].
- **Same containers everywhere**, on a laptop with Docker Compose and on Cloud Run.

---

## 5. Implementation

This section describes each component. File paths refer to the repository.

### 5.1 Producer (`producer/producer.py`)

*Author: Chandana*

The producer is a single Python process with four parts.

**Stream reader.** `read_stream()` opens the SSE endpoint with `requests` (connect timeout 10 s, read timeout 60 s, so a silent connection fails after a minute). It parses the SSE format line by line: an `id:` line sets the event id, `data:` lines are collected, and a blank line ends one message. Malformed JSON is logged and skipped.

**Resume with Last-Event-ID.** After a connection error the producer reconnects with the header `Last-Event-ID: <last id>`, so no events are skipped across the regular 15-minute disconnects [4]. One case is not covered: if a publish still fails after the Pub/Sub client's own retries, the event is counted as failed and logged, but not re-read (Table B1). The wait uses exponential backoff from 1 s up to 60 s.

**Filter and publisher.** `wanted()` keeps only `type == "edit"` and drops canary events, as Wikimedia asks [4]. The `Sink` class publishes each event asynchronously as JSON to `wiki-edits`, with `wiki` and `bot` as message attributes, and flushes pending messages on `SIGTERM`. A tiny HTTP server on `$PORT` returns counters as JSON, because a Cloud Run service must listen on a port. `DRY_RUN=1` prints events instead of publishing, so the producer runs without a cloud account.

### 5.2 Processor (`processor/processor.py`, `processor/transform.py`)

*Author: Chandana*

The processor uses a Pub/Sub StreamingPull subscriber with flow control (at most 1,000 outstanding messages), so memory stays bounded during a backlog. For every message, `transform.py` builds a bronze row (`event_id`, `ingest_ts`, the full JSON `payload`) and, for real edits with an id, a typed silver row. The silver row computes `bytes_changed`, takes event time from `meta.dt`, stores the three timestamps `ts`, `publish_ts` and `ingest_ts`, and does **not** copy the user name.

A `Batcher` flushes when 500 rows are waiting or every 2 seconds. A flush writes bronze and silver with `insert_rows_json` (legacy streaming inserts) and `row_ids = event_id`, which BigQuery uses for best-effort deduplication for up to one minute [30]. The processor **acks a message only after BigQuery accepted its rows**. With `skip_invalid_rows=True`, BigQuery stores the valid rows and reports the bad ones; the processor maps each rejected row back to its message and nacks only that one. If the whole request fails, every message in the batch is nacked. A message that is not valid JSON is acked and dropped, because it would never parse.

### 5.3 BigQuery tables and gold SQL (`sql/`)

*Author: Dinesh (bronze/silver DDL, migrations, history SQL, data-quality and evaluation SQL: Chandana)*

`01_create_tables.sql` creates the dataset and the bronze and silver tables (Section 6). `02_gold_views.sql` creates the dedup view and the gold views; all of them filter on `ts`, so BigQuery skips old partitions [22]. `03_history.sql` is a pure-SQL version of the PySpark history job that can run as a scheduled query. `04_migrations.sql` holds additive schema changes such as the `publish_ts` column; `ADD COLUMN IF NOT EXISTS` makes it safe to re-run, and `deploy.sh` runs it before every processor deploy. `05_data_quality.sql` holds nine data-quality checks and `06_evaluation.sql` the evaluation queries of Section 8.

### 5.4 Spike detection (`gold_spikes` view)

*Author: Chandana*

A spike is a minute with far more edits than usual. We use a z-score against a moving baseline, z(t) = (x(t) − μ(t)) / σ(t), where x(t) is the number of edits in minute t and μ(t), σ(t) are the mean and standard deviation over the 60 minutes *before* t. A minute is a spike when z > 3. In SQL the baseline is a window `RANGE BETWEEN 3600 PRECEDING AND 60 PRECEDING` on the minute's Unix seconds, so a missing minute does not shift the window and the current minute is not part of its own baseline; `SAFE_DIVIDE` handles σ = 0. Because detection is a SQL view, the processor holds no counters and could scale out without shared state.

For normally distributed counts, z > 3 would fire on about 0.135% of minutes, about 2 per day. In the 24 hours up to 9 December 2026, 10:48 UTC, 29 of 1,440 minutes (2.0%) were flagged, with a highest z-score of 16.9. Bursts are therefore about fifteen times more common than the bell curve predicts, because bots edit in batches (Section 10.1, item 5). We did not classify the causes of the 29 spikes.

### 5.5 Dashboard (`dashboard/app.py`, `dashboard/data.py`)

*Author: Dinesh*

The Streamlit dashboard has a **Live tab** (KPIs, edits per minute for the last hour split into bots and humans with spike markers, bot share per hour, and the top 10 articles of the last hour) and a **History tab** (edits and bot share per hour over up to 30 days, the daily rhythm and the top wikis). `data.py` hides the data source behind one interface with a fixed column contract; in demo mode it generates seeded data, so the dashboard runs without the cloud. Live queries are cached for 60 s and history queries for 10 minutes, so automatic refreshes cause at most one BigQuery query per minute per instance (up to 2 instances), however many people watch. Data on screen can therefore be up to about 2 minutes old; a "Refresh now" button clears the cache.

### 5.6 History job (`batch/history_job.py`, `batch/run_history.sh`)

*Author: Chandana*

The history job is a PySpark program [13], [31] on Dataproc Serverless, submitted by `run_history.sh` on runtime 2.2, with no cluster to manage; billing covers only the run time [27]. It reads the last 30 days of `silver_edits` through the Spark BigQuery connector, with the time filter pushed down to the Storage Read API so only those partitions are read. It drops canaries, keeps one row per `event_id` (earliest `ingest_ts`, the same rule as the dedup view), and overwrites `gold_hourly_history` and `gold_wiki_daily` in UTC. The transformation functions are unit-tested with a local Spark session.

### 5.7 Containers and deployment (`*/Dockerfile`, `docker-compose.yml`, `infra/`)

*Author: Dinesh (Dockerfiles and Docker Compose: Chandana)*

The producer, processor and dashboard each have a Dockerfile based on `python:3.12-slim` [32] with a non-root user. Locally, `docker compose up --build` runs the producer, the processor (printing rows instead of writing to BigQuery) and the dashboard in demo mode against the Pub/Sub emulator, with no cloud access. In the cloud, `infra/setup.sh` (safe to re-run) creates Pub/Sub with the dead-letter topic, the BigQuery objects, Artifact Registry and one service account per component; `infra/deploy.sh` builds each image with Cloud Build and deploys it to Cloud Run. The producer and processor run as always-on workers (`--no-cpu-throttling`, one instance, 1 vCPU, 512 MiB, not public), because their loops need CPU outside HTTP requests [33]. The dashboard scales from 0 to 2 instances. `infra/teardown.sh` deletes the three services and keeps all data; it is our main cost switch.

### 5.8 Tests and continuous integration (`tests/`, `.github/workflows/tests.yml`)

*Author: Chandana*

The repository has 38 unit tests in six files. The most important ones check the reliability rules: a message is acked only after a successful write, a failed write leads to nacks, only the message of a rejected row is nacked, and canaries and non-edits reach bronze only. Further tests cover the transformation, the producer filter, the dashboard's column contracts, the PySpark job and the SQL files (every silver query has a partition filter). GitHub Actions runs them with Python 3.12, Java 17 and PySpark 3.5 on every push, without any Google Cloud credentials.

---

## 6. Data model

### 6.1 Bronze and silver

*Author: Chandana*

The full schemas are in Appendix A (Tables A2 and A3).

**Bronze** (`wiki.bronze_events`: `event_id`, `ingest_ts`, raw JSON `payload`; partitioned by ingest date, partitions expire after 30 days) stores every published event exactly as received. Because the producer already drops non-edits and canary events, these are edits only. It is the source for rebuilding silver with new logic. It also protects us against upstream schema changes: a new field in the Wikimedia JSON is kept in bronze even if silver ignores it.

**Silver** (`wiki.silver_edits`, no expiry) has one typed row per edit with 14 columns, including the three timestamps `ts`, `publish_ts` and `ingest_ts`. It is partitioned by event date because almost every query filters on recent event time. It is clustered by `wiki` and `is_bot` because the gold views group and filter on these columns [22], [23]. Silver contains no user names (data minimisation, Section 9).

**Deduplicated silver.** `wiki.silver_edits_dedup` is a view. It keeps one row per `event_id` (the earliest `ingest_ts`) using `ROW_NUMBER()`. It only looks at the last 2 days, which is all the live gold views need. It also removes canary rows, as a defensive filter; none were found (Table 3).

### 6.2 Gold

*Author: Dinesh (`gold_spikes`: Chandana)*

The gold layer has four live views, `gold_edits_per_minute`, `gold_bot_share_hourly`, `gold_top_pages_1h` and `gold_spikes`, and two batch tables, `gold_hourly_history` and `gold_wiki_daily` (Table A3). The live gold objects are **views**: always up to date, no scheduler, and small because they read only recent partitions. The history objects are **tables**, because they cover up to 30 days and the dashboard should not rescan that much data on every refresh. One column contract in `dashboard/data.py`, checked by tests, keeps the SQL, the PySpark job and the dashboard from drifting apart.

---

## 7. Reliability and delivery semantics

*Author: Chandana*

### 7.1 The guarantee: at-least-once, with idempotent reads

Our pipeline is **at-least-once end to end**. It does not claim exactly-once. Correct counts come from deduplication on the Wikipedia event id. This is the standard pattern of at-least-once delivery plus idempotent processing [34].

Pub/Sub delivers at-least-once; a message may be delivered more than once, even after a successful acknowledgement [35]. Duplicates can enter in three places. **Producer reconnect:** after a resume with Last-Event-ID an event may be sent again, with a new Pub/Sub message id but the same Wikipedia `meta.id`. **Crash between write and ack:** if the processor stops after BigQuery stored a batch but before the acks arrive, the messages are written again. **Lease expiry:** if the processor freezes before acking, the lease runs out and Pub/Sub redelivers. We set a 60 s ack deadline (the default is 10 s), and the client extends leases while a message is processed, so a slow batch alone does not cause redelivery.

### 7.2 No loss: ack after write

The processor acks a message only after BigQuery has stored its rows (Section 5.2). If the processor crashes, unacked messages stay in the subscription for 7 days (our retention setting; up to 31 days is possible) and are delivered again, so the processor could be down for days without losing data.

### 7.3 No double counting: two dedup layers

- **insertId.** Each row is inserted with `row_ids = event_id`. BigQuery drops a repeat with the same id, but only on a best-effort basis and for up to one minute. Google says this should not be relied on to guarantee that there are no duplicates [30].
- **Dedup on read.** The real guarantee comes from the read side. `silver_edits_dedup` keeps one row per `event_id`. The PySpark job and `03_history.sql` apply the same rule. Every gold object reads deduplicated data.

We deduplicate on the Wikipedia event id and not on the Pub/Sub message id, because only the event id stays the same when the producer publishes an event again.

The measured duplicate rate is 0.74%: 13,345 duplicate rows among 1,810,001 raw silver rows (1,796,656 distinct event IDs), over the 24 hours up to 9 December 2026, 10:48 UTC. We classified every extra copy by its cause (method in Appendix C). All 13,345 duplicates of the 24-hour figure came from the replay test in Section 7.5. In normal operation there were only **21 Pub/Sub redeliveries in 25 hours** (about 0.001% of the edits) and **no** events published twice, so producer reconnects created no duplicates in this window. After deduplication the rate is 0 (`silver_edits_dedup`, by construction).

### 7.4 Poison messages: dead-letter topic

A message that fails again and again must not be retried forever. `setup.sh` configures the subscription with the dead-letter topic `wiki-edits-dlq` and **15 maximum delivery attempts** [36], with retries backing off from 10 s to 600 s. We chose 15 attempts on purpose. When BigQuery is down, *healthy* messages are nacked too. With backoff up to 10 minutes, 15 attempts cover an outage of roughly 1.5 to 2 hours before healthy messages would be dead-lettered (our estimate from the retry settings; Pub/Sub counts delivery attempts only approximately [36]). Dead letters stay in the subscription `wiki-edits-dlq-inspect` for 7 days. After the cause is fixed they can be republished to `wiki-edits`.

Dead-lettered messages during the measurement window: **0** (`scripts/ops/dlq_inspect.sh`, 9 December 2026).

### 7.5 Replay

There are two replay paths, in line with the Kappa idea [10]:

- **Pub/Sub seek.** The topic keeps messages for 7 days. `gcloud pubsub subscriptions seek wiki-edits-processor --time=<T>` makes the subscription deliver the retained messages published after time T again [18]. The processor writes them again, and dedup removes the copies.
- **Rebuild from bronze.** Bronze holds every raw event for 30 days. Silver could be rebuilt from bronze with SQL if the silver logic changes.

`scripts/ops/replay_demo.sh` tests this. On 9 December 2026 we rewound the subscription by 10 minutes. In the 8-minute check window, raw silver grew from 10,945 to 21,890 rows, because every message was written a second time, while distinct event IDs and deduplicated rows stayed at 10,945. Over the full 10 minutes the replay wrote 13,345 copies, all within 39 s of the seek (at least about 340 messages/s). The test passed: a replay changes no deduplicated count. The step-by-step record is in Appendix C. Topic retention is the replay source; as a precaution the subscription also retains acknowledged messages for 7 days (about USD 3.5 per month, Table D1).

### 7.6 Failure modes

Table B1 in Appendix B lists each failure case and how the system reacts. A processor crash, a BigQuery outage or one invalid row lose nothing: the messages are redelivered or wait in the dead-letter topic. Data can be lost in only three cases. A producer restart loses the in-memory last event id, so edits during the restart gap can be missed (Section 10.1). A publish that still fails after the client's retries is logged but not re-read; we saw none. A malformed JSON message is dropped by design, because it can never be parsed.

### 7.7 Late and out-of-order events

Gold views group by event time `ts`, so an event that arrives late still lands in the correct minute [28]. Message order does not matter, so we did not enable Pub/Sub message ordering. The most recent minutes can still grow while late events arrive. The share of events that arrive more than 2 minutes after their event time was 0.79% in the 24 hours up to 9 December 2026, 12:40 UTC. Almost all of this is our own backlog test (Section 8.3), which deliberately held about 14,900 edits back for up to 10 minutes. Leaving out the test window (10:55–11:12 UTC), the late share was **0.000%** (rounded to three decimals) of 1,866,480 edits from 9 December, 08:38 UTC to 10 December, about 09:50 UTC. In normal operation practically no edit arrives more than 2 minutes late.

---

## 8. Evaluation

*Author: Chandana*

### 8.1 Method

We measure on the deployed system. The measurement window runs from 9 December 2026, 08:38 UTC, when the final version was deployed, to 12:40 UTC; some queries cover the 24 hours before they were run, and we say so where this applies. Three follow-up queries over the same fixed past windows were run on 10 December (`scripts/run_review_queries.sh`). The evaluation SQL is in `sql/06_evaluation.sql`.

Each silver row has three timestamps: `ts` (event time, `meta.dt`, set by Wikimedia's event intake with millisecond precision), `publish_ts` (Pub/Sub publish time, set by the Pub/Sub server) and `ingest_ts` (the time the processor received the message, before batching). Latency percentiles use `APPROX_QUANTILES` on the first copy of each event (`silver_edits_dedup`). `publish_ts` exists only for rows written after the column was added. Older rows have NULL there and are left out of the per-stage split.

**Threats to validity.**

- **Clocks.** `ts` comes from Wikimedia's servers, `publish_ts` from Google's. Among 1,866,480 edits no publish time was earlier than the event time (smallest gap 0.075 s), so clock differences are too small to distort the results.
- **What is not included.** `ingest_ts` is taken before batching, so the batching wait (up to 2 s) and the insert are excluded; streamed rows are queryable as soon as the insert returns [30]. `meta.dt` is slightly after the editor pressed save. The dashboard adds up to about 2 minutes of cache and refresh delay.
- **Short window.** Traffic varies by time of day and weekday, so one day may not be typical.

### 8.2 Latency

Table 2 shows the latency of each stage.

**Table 2. Latency in seconds, 162,488 events from 08:38 to 10:39 UTC on 9 December 2026.**

| Measure | p50 | p95 | p99 | max |
|---|---|---|---|---|
| End to end: `ingest_ts − ts` | 0.49 | 0.94 | 1.14 | 17.88 |
| Source → Pub/Sub: `publish_ts − ts` | 0.47 | 0.92 | 1.10 | 2.68 |
| Pub/Sub → processor: `ingest_ts − publish_ts` | 0.01 | 0.03 | 0.04 | 17.05 |

Dashboard freshness, the age of the newest row when the page loads (`CURRENT_TIMESTAMP() − MAX(ingest_ts)`), was 2 s when measured on 9 December 2026 at 12:40 UTC. A user sees this plus up to about 2 minutes of cache and refresh delay.

**Interpretation.** Goal G1 is met: 95% of edits reach the processor within 0.94 s of Wikimedia's event time, and 99% within 1.14 s. Including up to 2 s of batching and the insert, edits are queryable within about 3 s. Almost all of the time is spent before Pub/Sub, in Wikimedia's stream and the producer (0.47 s of the 0.49 s median); Pub/Sub → processor takes about 10 ms. The rare 17 s maximum is most likely a redelivery or a short processor pause; we did not investigate it.

### 8.3 Throughput, duplicates and data quality

Table 3 summarises throughput and data quality.

**Table 3. Throughput and data quality (most rows cover the 24 hours up to 9 Dec 2026, 10:48 UTC).**

| Measure | Value | Source |
|---|---|---|
| Mean edits per second | 20.8 (1,796,549 edits in 24 h) | silver, per minute |
| Peak edits in one minute | 2,521 (42.0/s), 8 Dec 23:07 UTC | `gold_edits_per_minute` |
| Duplicate rate in raw silver | 0.74%, all of it from the replay test; 21 redeliveries in 25 h (about 0.001%) otherwise | `silver_edits` |
| Late events (> 2 min) in normal operation | 0.000% of 1,866,480 edits (backlog test excluded) | `silver_edits_dedup` |
| Backlog catch-up, one instance | about 375 events/s on average for about 45 s, peak 1,392 in one second | `silver_edits` (`ingest_ts`) |
| Canary rows in bronze before the producer filter (until 9 Dec 08:38 UTC) | 0 of 2,453,844 | `bronze_events` |
| Dead-lettered messages | 0 (DLQ empty on 9 Dec, 10:39 UTC) | Cloud Monitoring, `dlq_inspect.sh` |
| Bot-flagged share, all wikis (24 h, queried 12:40 UTC) | 44.9% of 1,797,810 edits. Top wikis: Commons 619,338 (79.6% bot), Wikidata 584,141 (7.0% bot), English Wikipedia 183,790 (32.3% bot) | `silver_edits_dedup` |

The bot share covers all wikis, including Wikidata and Commons, so it should not be compared directly with studies of English Wikipedia alone; Steiner also separated Wikidata from the Wikipedias [3]. It counts edits with the bot flag set. Much automated Wikidata work runs through tools such as QuickStatements under normal accounts without the flag, so the shares are lower bounds on automation.

All nine checks in `sql/05_data_quality.sql` (listed in Appendix C) passed with 0 failing rows on 9 December 2026, over about 1.8 million silver rows, and again at 10:48 UTC after the replay test.

**Headroom (backlog-drain test).** `scripts/ops/backlog_test.sh` pauses the processor so that a backlog builds up, then resumes it [37]. On 9 December 2026 we paused it for 10.6 minutes and the backlog peaked at 14,878 messages. Pub/Sub's own metrics reported the backlog cleared 179 s after the restart, but they are sampled only every 60 s and arrive late. Counting the rows the processor received per second (`ingest_ts`) shows the real picture: one instance caught up in **about 45 s**, at about 375 rows/s on average and up to 1,392 in a single second, then settled at the live rate (Appendix C). That is about **18×** the mean live rate and about **9×** the busiest minute. CPU stayed at about 20% of one vCPU and memory at 20–25% of 512 MiB, so the limit was the round trips to BigQuery and flow control (at most 1,000 messages in progress), not the machine.

### 8.4 Cost

The cost model is an **estimate** at Google Cloud list prices for Frankfurt, read on 8 December 2026 [17], [16], [12], [38]; Frankfurt is about 20% dearer for Cloud Run than the cheapest regions, but keeps the data in the EU. It assumes the planned 15 events/s (about 39 million events and 56 GiB of raw JSON per month) and two always-on workers with 1 vCPU and 0.5 GiB each. Table 4 groups the result; Appendix D gives every formula and assumption (Table D1) and the effect of our cost decisions (Table D2). At the measured 20.8 events/s the data-dependent items would cost about USD 6 more per month.

**Table 4. Estimated monthly cost in USD at list price (summary of Table D1).**

| Component | 1x (15 ev/s) | 10x | 100x |
|---|---|---|---|
| Cloud Run producer + processor (always on) | 114.6 | about 175 | about 355 |
| Pub/Sub throughput and 7-day retention | 7.5 | about 79 | about 790 |
| BigQuery streaming inserts, storage and queries | 7.6 | about 78–108 | about 780+ |
| Spark serverless history job (daily) | 4.6 | about 10 | about 50 |
| Dashboard, Artifact Registry, Cloud Build | about 0 | about 0 | about 0 |
| **Total (estimate)** | **about 134** | **about 340–370** | **about 2,000+** |

- **Fixed compute, linear data.** At 1x the two always-on workers are about USD 115 of USD 134, or 85%, independent of load. All data costs grow linearly.
- **At 100x the picture flips.** Pub/Sub and BigQuery ingestion become about 70% of the bill. The cheapest lever is then the Storage Write API with its 2 TiB monthly free tier, which would bring the total to about USD 1,600 [12], [39].
- **Cost decisions.** Scaling the dashboard to zero and running the history job serverless each save about 99% against always-on alternatives; bronze expiry keeps storage flat; partitioned queries read about 22 MiB each on average (Table D2).

Actual billed cost for the deployment period: the Billing overview for 1–9 December 2026 shows a gross cost of USD 6.49. Education credits covered all of it, so the net amount was USD 0.00. Billing data can lag by up to a day. The always-on workers also ran for only part of this period, so this figure cannot be compared directly with the estimate of about USD 4.40 a day.

### 8.5 Scalability to 10x and 100x

**Pub/Sub and BigQuery** scale out on their own; at 100x the main constraint is cost, not capacity. We did not check the per-project quotas, so we do not claim that 100x works without changes. **Processor:** it is stateless and pulls from a shared subscription, so more instances split the load. Today `deploy.sh` pins it to one instance, which already caught up at about 375 events/s (Section 8.3); scaling means raising `--max-instances` and repeating the drain test. Likely bottlenecks are the latency of each `insertAll` call and the Python global interpreter lock. **Producer:** it cannot scale out, because each instance would publish every event again. Wikipedia's edit rate is bounded, so one producer is probably enough at 10x; at 100x the stream would have to be split at the source, for example per wiki. **At 100x** we would move to the Storage Write API (about USD 386 per month saved, estimate) and turn the live gold views into incrementally refreshed tables. Shortening the 7-day topic retention would save about USD 351 per month at 100x, but it would weaken replay, a Kappa trade-off.

## 9. Security and IAM

*Author: Dinesh*

### 9.1 Least privilege with one service account per component

`setup.sh` creates one service account per Cloud Run service (Table B2 in Appendix B). The producer may only publish to the topic `wiki-edits`. The processor may only pull from its subscription and write to BigQuery (`bigquery.dataEditor`). The dashboard may only read BigQuery and run queries (`bigquery.dataViewer`, `bigquery.jobUser`). The producer cannot read BigQuery. The dashboard cannot write anything. The processor cannot publish. A bug or a leaked token in one service therefore cannot spread to the other stages. Within BigQuery the grants are still broad (see the known gaps below).

### 9.2 Network, secrets and privacy

The producer and processor are not public (`--no-allow-unauthenticated`). Only the read-only dashboard is public, so the course can open it without a Google login. The system has no secrets of its own: the stream needs no key, services use their attached service accounts, so no key files exist in code or images, and CI has no Google Cloud credentials. Images run as a non-root user.

User names are personal data. They are kept only in raw form: in bronze, whose partitions expire after 30 days, and in Pub/Sub retention for 7 days. Silver, gold and the dashboard never contain them, because the analysis needs only the bot flag. This follows the GDPR's data-minimisation principle [40].

**Known gaps.** The processor's `bigquery.dataEditor` and the dashboard's `bigquery.dataViewer` are granted at project level. So the public dashboard's service account could technically read `bronze_events`, which contains user names, and the processor could delete any table. Narrowing both to the `wiki` dataset, and giving the dashboard access only to the gold views (authorized views), would close this. The history job and Cloud Build use the Compute Engine default service account; a dedicated account would be tighter.

---

## 10. Limitations and future work

*Authors: both*

### 10.1 Limitations

1. **Legacy streaming inserts.** Google now recommends the Storage Write API [30], [39]. At 1x the difference is only about USD 6 per month (estimate), but it grows with load.
2. **Single producer.** The last event id is kept only in memory. After a container restart the producer reconnects at the live position, so edits during the gap can be missed. Storing the id in a small table or in Cloud Storage would close this gap.
3. **Workers on Cloud Run services.** The producer and processor are long-running loops deployed as *services* with a health endpoint. Cloud Run worker pools, generally available since April 2026, are built for this kind of background work [41] and are cheaper: about USD 37 instead of about USD 60 per worker per month in Frankfurt, which would lower the 1x total from about USD 134 to about USD 89 (estimate).
4. **Dedup horizon.** `silver_edits_dedup` looks back 2 days, so a replay of older data would leave duplicates outside the live window. The history job dedups over its full 30 days.
5. **Simple spike detector.** The z-score ignores the daily rhythm and assumes roughly normal counts, so bot batches trigger spikes. A median-based modified z-score (flag at |M| > 3.5) would be more robust [42]. In the first hour of the 24-hour view the baseline is also shorter than 60 minutes.
6. **Bash instead of declarative infrastructure.** `setup.sh` is idempotent, but unlike Terraform it does not detect drift.
7. **Short measurement window.** The evaluation covers about two hours of per-stage latency data (08:38–10:39 UTC on 9 December) and queries over the preceding 24 hours. We did not check completeness end to end (for example against the MediaWiki API) or the quotas for 100x load, and weekly patterns are not covered.

### 10.2 Future work

Move the processor to the **Storage Write API** [39] and run both workers as **worker pools** [41], scaled on the Pub/Sub backlog with Google's external autoscaler [43]; **persist the last event id** so the producer resumes exactly after a restart; compare each minute with the same time on previous days for **better anomaly detection**; and describe the infrastructure in **Terraform**. Monitoring exists: `scripts/ops/setup_monitoring.sh` created four alert policies (dead letters, old unacked messages, no running processor, 5xx bursts) and a health dashboard on 9 December 2026, but no e-mail channel is attached yet; the next step is to attach one and run the data-quality checks on a schedule.

We deliberately did **not** build Pub/Sub exactly-once delivery, which works only for same-region pull subscribers, adds latency and would still not make the BigQuery write exactly-once [44]; exactly-once BigQuery writes with committed streams, which add much complexity for the same counts [39]; or Dataflow (Section 3.5). A simpler alternative we did not evaluate is a **Pub/Sub BigQuery subscription**, which writes messages straight into a table with no subscriber code and is also at-least-once [45]. It cannot build our typed silver row or drop the user name before storage, so it could only replace the bronze path.

---

## 11. Conclusion

*Authors: both*

Wikipedia Live Pulse shows that a small Kappa pipeline on managed Google Cloud services can turn a public event stream into a live, trustworthy dashboard. Measured against the goals of Section 1.3:

- **G1 Freshness: met.** 95% of edits reached the processor within 0.94 s of Wikimedia's event time (plus up to about 2 s for batching and the insert).
- **G2 No data loss: met in our tests.** Pub/Sub held 14,878 messages while the processor was paused, one instance caught up in about 45 s, and the dead-letter topic stayed empty. A producer restart remains a risk, and end-to-end completeness was not measured.
- **G3 Correct counts: met.** All 0.74% raw duplicates came from our replay test; normal operation produced 21 redeliveries in 25 hours, and the deduplicated view had none.
- **G4 Low cost: met.** About USD 134 a month at list price, 85% of it for two always-on workers that `teardown.sh` removes when idle; the bill for 1–9 December was USD 6.49, covered by credits.
- **G5 Reproducibility: met.** The same containers run locally and in the cloud, and 38 tests run on every push.
- **G6 Privacy: met for the analysis tables.** User names stay only in raw form in bronze (30 days) and Pub/Sub (7 days); the dashboard's project-level read grant is a known gap. The next steps are a better anomaly baseline, faster BigQuery writes, a persisted producer bookmark and worker pools, all on the same single processing path.

## 12. Contributions

*Authors: both*

**Table 5. Contribution matrix (L = lead, S = support).**

| Area | Chandana | Dinesh |
|---|---|---|
| Producer, processor, dead-letter topic and retry policy | L | – |
| Bronze and silver DDL, migrations, spike detection, data-quality and evaluation SQL | L | – |
| Dockerfiles, Docker Compose, PySpark history job and `03_history.sql` | L | – |
| Tests and CI, architecture diagram, evaluation measurements | L | – |
| Gold SQL views (`02_gold_views.sql`) | S | L |
| Dashboard (Streamlit, demo mode) | S | L |
| Deployment scripts (`setup.sh`, `deploy.sh`, `teardown.sh`) and IAM | S | L |

Chandana built most of the pipeline; both of us can explain every component. GitHub shows 24 commits (27 November to 10 December 2026), all under Chandana's Git identity.

**Use of AI tools.** We used an AI assistant (Claude, Anthropic) to draft and debug parts of the code, to check designs against the Google Cloud documentation and to structure and language-edit this report. We made the architecture decisions, ran the deployment and every measurement ourselves, tested all AI-generated code and verified all facts and references. We take full responsibility for the content.

---

## References

[1] A. Halfaker and J. Riedl, "Bots and cyborgs: Wikipedia's immune system," *Computer*, vol. 45, no. 3, pp. 79–82, Mar. 2012, doi: 10.1109/MC.2012.82.

[2] L. Zheng, C. M. Albano, N. M. Vora, F. Mai, and J. V. Nickerson, "The roles bots play in Wikipedia," *Proc. ACM Hum.-Comput. Interact.*, vol. 3, no. CSCW, pp. 1–20, Nov. 2019, doi: 10.1145/3359317.

[3] T. Steiner, "Bots vs. Wikipedians, anons vs. logged-ins," in *Proc. 23rd Int. Conf. World Wide Web (WWW '14 Companion)*, Seoul, Korea, Apr. 2014, pp. 547–548, doi: 10.1145/2567948.2576948.

[4] Wikimedia Foundation, "Event Platform/EventStreams HTTP Service," *Wikitech*. [Online]. Available: https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service (accessed Dec. 8, 2026).

[5] Wikimedia Foundation, "EventStreams," OpenAPI documentation. [Online]. Available: https://stream.wikimedia.org/?doc (accessed Dec. 8, 2026).

[6] Wikimedia Foundation, "Policy:Wikimedia Foundation User-Agent Policy," *Wikimedia Foundation Governance Wiki*. [Online]. Available: https://foundation.wikimedia.org/wiki/Policy:Wikimedia_Foundation_User-Agent_Policy (accessed Dec. 8, 2026).

[7] Wikimedia Foundation, "mediawiki/recentchange" JSON Schema (latest), *Wikimedia Event Schemas*. [Online]. Available: https://schema.wikimedia.org/repositories/primary/jsonschema/mediawiki/recentchange/latest.yaml (accessed Dec. 8, 2026).

[8] N. Marz, "How to beat the CAP theorem," *thoughts from the red planet* (blog), Oct. 13, 2011. [Online]. Available: http://nathanmarz.com/blog/how-to-beat-the-cap-theorem.html (accessed Dec. 8, 2026).

[9] N. Marz and J. Warren, *Big Data: Principles and Best Practices of Scalable Real-Time Data Systems*. Shelter Island, NY, USA: Manning, 2015.

[10] J. Kreps, "Questioning the Lambda Architecture," *O'Reilly Radar*, Jul. 2, 2014. [Online]. Available: https://www.oreilly.com/radar/questioning-the-lambda-architecture/ (accessed Dec. 8, 2026).

[11] J. Kreps, N. Narkhede, and J. Rao, "Kafka: A distributed messaging system for log processing," in *Proc. Int. Workshop Networking Meets Databases (NetDB)*, Athens, Greece, Jun. 2011. [Online]. Available: https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf (accessed Dec. 8, 2026)

[12] Google Cloud, "BigQuery pricing." [Online]. Available: https://cloud.google.com/bigquery/pricing (accessed Dec. 8, 2026).

[13] M. Zaharia *et al.*, "Apache Spark: A unified engine for big data processing," *Commun. ACM*, vol. 59, no. 11, pp. 56–65, Nov. 2016, doi: 10.1145/2934664.

[14] M. Armbrust, A. Ghodsi, R. Xin, and M. Zaharia, "Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics," in *Proc. Conf. Innovative Data Systems Research (CIDR)*, Jan. 2021. [Online]. Available: https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf (accessed Dec. 8, 2026)

[15] M. Armbrust *et al.*, "Delta Lake: High-performance ACID table storage over cloud object stores," *Proc. VLDB Endow.*, vol. 13, no. 12, pp. 3411–3424, Aug. 2020, doi: 10.14778/3415478.3415560.

[16] Google Cloud, "Pub/Sub pricing." [Online]. Available: https://cloud.google.com/pubsub/pricing (accessed Dec. 8, 2026).

[17] Google Cloud, "Cloud Run pricing." [Online]. Available: https://cloud.google.com/run/pricing (accessed Dec. 8, 2026).

[18] Google Cloud, "Replay and purge messages with seek," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/replay-overview (accessed Dec. 8, 2026).

[19] Databricks, "What is the medallion lakehouse architecture?," *Databricks Documentation*. [Online]. Available: https://docs.databricks.com/aws/en/lakehouse/medallion (accessed Dec. 8, 2026).

[20] S. Melnik *et al.*, "Dremel: Interactive analysis of web-scale datasets," *Proc. VLDB Endow.*, vol. 3, no. 1–2, pp. 330–339, Sep. 2010, doi: 10.14778/1920841.1920886.

[21] S. Melnik *et al.*, "Dremel: A decade of interactive SQL analysis at web scale," *Proc. VLDB Endow.*, vol. 13, no. 12, pp. 3461–3472, Aug. 2020, doi: 10.14778/3415478.3415568.

[22] Google Cloud, "Introduction to partitioned tables," *BigQuery Documentation*. [Online]. Available: https://docs.cloud.google.com/bigquery/docs/partitioned-tables (accessed Dec. 8, 2026).

[23] Google Cloud, "Introduction to clustered tables," *BigQuery Documentation*. [Online]. Available: https://docs.cloud.google.com/bigquery/docs/clustered-tables (accessed Dec. 8, 2026).

[24] P. Mell and T. Grance, "The NIST definition of cloud computing," Nat. Inst. Standards Technol., Gaithersburg, MD, USA, NIST Spec. Publ. 800-145, 2011, doi: 10.6028/NIST.SP.800-145.

[25] B. Burns, B. Grant, D. Oppenheimer, E. Brewer, and J. Wilkes, "Borg, Omega, and Kubernetes," *Commun. ACM*, vol. 59, no. 5, pp. 50–57, May 2016, doi: 10.1145/2890784.

[26] Google Cloud, "What is Cloud Run," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/overview/what-is-cloud-run (accessed Dec. 8, 2026).

[27] Google Cloud, "Managed Service for Apache Spark serverless overview" (formerly Dataproc Serverless), *Google Cloud Documentation*. [Online]. Available: https://docs.cloud.google.com/managed-spark/docs/serverless-overview (accessed Dec. 8, 2026).

[28] T. Akidau *et al.*, "The Dataflow Model: A practical approach to balancing correctness, latency, and cost in massive-scale, unbounded, out-of-order data processing," *Proc. VLDB Endow.*, vol. 8, no. 12, pp. 1792–1803, Aug. 2015, doi: 10.14778/2824032.2824076.

[29] Google Cloud, "Dataflow streaming modes," *Dataflow Documentation*. [Online]. Available: https://docs.cloud.google.com/dataflow/docs/guides/streaming-modes (accessed Dec. 8, 2026).

[30] Google Cloud, "Streaming data into BigQuery," *BigQuery Documentation*. [Online]. Available: https://docs.cloud.google.com/bigquery/docs/streaming-data-into-bigquery (accessed Dec. 8, 2026).

[31] M. Armbrust *et al.*, "Spark SQL: Relational data processing in Spark," in *Proc. 2015 ACM SIGMOD Int. Conf. Management of Data*, 2015, pp. 1383–1394, doi: 10.1145/2723372.2742797.

[32] D. Merkel, "Docker: Lightweight Linux containers for consistent development and deployment," *Linux Journal*, vol. 2014, no. 239, Art. no. 2, Mar. 2014.

[33] Google Cloud, "Billing settings for services," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/configuring/billing-settings (accessed Dec. 8, 2026).

[34] M. Kleppmann, *Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems*. Sebastopol, CA, USA: O'Reilly Media, 2017, ch. 11.

[35] Google Cloud, "Subscription overview," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/subscription-overview (accessed Dec. 8, 2026).

[36] Google Cloud, "Handling message failures," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/handling-failures (accessed Dec. 8, 2026).

[37] Google Cloud, "Monitor Pub/Sub," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/monitoring (accessed Dec. 8, 2026).

[38] Google Cloud, "Managed Service for Apache Spark (formerly Dataproc) pricing." [Online]. Available: https://cloud.google.com/dataproc-serverless/pricing (accessed Dec. 8, 2026).

[39] Google Cloud, "Introduction to the Storage Write API (gRPC)," *BigQuery Documentation*. [Online]. Available: https://docs.cloud.google.com/bigquery/docs/write-api-grpc (accessed Dec. 8, 2026).

[40] "Regulation (EU) 2016/679 of the European Parliament and of the Council (General Data Protection Regulation)," *Off. J. Eur. Union*, vol. L 119, pp. 1–88, May 2016, Art. 5(1)(c).

[41] Google Cloud, "Deploy worker pools," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/deploy-worker-pools (accessed Dec. 8, 2026).

[42] NIST/SEMATECH, "Detection of outliers," in *e-Handbook of Statistical Methods*, sec. 1.3.5.17. [Online]. Available: https://www.itl.nist.gov/div898/handbook/eda/section3/eda35h.htm (accessed Dec. 10, 2026).

[43] Google Cloud, "Autoscale worker pools based on Pub/Sub queue volume," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/tutorials/autoscale-workerpools-pubsub (accessed Dec. 10, 2026).

[44] Google Cloud, "Exactly-once delivery," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery (accessed Dec. 8, 2026).

[45] Google Cloud, "BigQuery subscriptions," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/bigquery (accessed Dec. 10, 2026).

---

## Appendix A. Data dictionary

*Authors: both*

**Table A1. Fields of the `recentchange` event used by the pipeline.**

| Field | Meaning | Used for |
|---|---|---|
| `meta.id` | Unique event id (UUID) | Deduplication key |
| `meta.dt` | Event time (ISO 8601, UTC) | Event-time aggregation |
| `meta.domain` | Domain, e.g. `en.wikipedia.org`; `canary` for test events | Canary filter |
| `type` | `edit`, `new`, `log`, `categorize`, ... | Keep edits only |
| `wiki` | Database name, e.g. `enwiki`, `wikidatawiki` | Per-wiki analysis |
| `title`, `namespace` | Page title, namespace (0 = article) | Top pages |
| `bot` | Bot flag of the editing account | Bot share |
| `minor` | Minor-edit flag | Silver column |
| `length.old`, `length.new` | Page size before and after | Bytes changed |
| `revision.new` | New revision id | Silver column |
| `user` | User name | Kept in bronze only |

**Table A2. Bronze and silver tables.**

| Table | Partitioning / clustering | Retention | Columns |
|---|---|---|---|
| `wiki.bronze_events` | Partitioned by `DATE(ingest_ts)` | Partitions expire after 30 days | `event_id`, `ingest_ts`, `payload` (raw JSON string) |
| `wiki.silver_edits` | Partitioned by `DATE(ts)`, clustered by `wiki`, `is_bot` | No expiry | `event_id`, `ts`, `wiki`, `domain`, `title`, `namespace`, `is_bot`, `is_minor`, `length_old`, `length_new`, `bytes_changed`, `revision_new`, `publish_ts`, `ingest_ts` |

**Table A3. Gold views and tables.**

| Object | Type | Grain | Columns | Used by |
|---|---|---|---|---|
| `gold_edits_per_minute` | View | Minute, last 24 h | `minute`, `edits`, `bot_edits`, `human_edits` | Live chart, KPIs |
| `gold_bot_share_hourly` | View | Hour, last 24 h | `hour`, `edits`, `bot_share_pct` | Live chart |
| `gold_top_pages_1h` | View | Page, last hour, articles only (namespace 0) | `wiki`, `title`, `edits`, `bot_edits`, `net_bytes` | Top-10 table |
| `gold_spikes` | View | Minute | `minute`, `edits`, `mean_prev_60`, `z_score`, `is_spike` | Spike markers, KPI |
| `gold_hourly_history` | Table (batch) | UTC date and hour | `date`, `hour`, `edits`, `bot_edits`, `bot_share_pct` | History tab |
| `gold_wiki_daily` | Table (batch) | UTC date and wiki | `date`, `wiki`, `edits`, `bot_share_pct` | History tab |

## Appendix B. Failure modes and service accounts

*Authors: both*

**Table B1. Failure modes and how the system reacts.**

| Failure | What happens | Data lost? |
|---|---|---|
| SSE connection drops (about every 15 min) | Producer reconnects with Last-Event-ID, backoff 1–60 s | No (possible duplicates, removed by dedup) |
| Producer container restarts | The in-memory last id is lost; the producer reconnects at the live position | Edits during the restart gap can be missed (Section 10) |
| Processor crashes | Unacked messages are redelivered | No |
| BigQuery outage | Whole batch nacked; retried with backoff; after 15 attempts moved to the DLQ | No (DLQ can be replayed) |
| One invalid row | Only that message is nacked; after 15 attempts it goes to the DLQ | No |
| Malformed JSON message | Acked and dropped, counted as skipped | Yes, by design (it can never be parsed) |
| Publish fails after the Pub/Sub client's retries | Counted as failed and logged; the producer does not re-read it | Yes (rare; we saw none) |
| Canary test event | Dropped by the producer; silver and gold also filter it | Intended |
| Dashboard instance stops | The next request starts a new instance | No (read-only) |

**Table B2. Service accounts and roles.**

| Service account | Role | Scope | Why |
|---|---|---|---|
| `wiki-producer` | `roles/pubsub.publisher` | Topic `wiki-edits` only | Publish events |
| `wiki-processor` | `roles/pubsub.subscriber` | Subscription `wiki-edits-processor` only | Pull and ack |
| `wiki-processor` | `roles/bigquery.dataEditor` | Project | Streaming inserts into bronze and silver |
| `wiki-dashboard` | `roles/bigquery.dataViewer`, `roles/bigquery.jobUser` | Project | Read gold, run queries |
| Pub/Sub service agent | `roles/pubsub.publisher` on the DLQ; `roles/pubsub.subscriber` on the subscription | Resource | Forward dead letters |
| Compute Engine default SA | Cloud Build builder, Dataproc worker, BigQuery data editor, job user, read session user | Project | Build images, run the history job |

## Appendix C. Test records

*Author: Chandana*

**Duplicate classification (Section 7.3).** We classified every extra copy for event times from 8 December, 10:00 to 9 December, 11:00 UTC (query of 10 December 2026, `scripts/run_review_queries.sh`). A copy written during the replay test (10:41–10:43 UTC) counts as replay. Otherwise, a copy with the same Pub/Sub publish time as the first copy is a Pub/Sub redelivery, and a copy with a new publish time was published twice by the producer. Result: 13,345 replay copies, 21 Pub/Sub redeliveries, no events published twice. The raw output is in `evaluation/results/review_queries_2026-12-10.md`.

**Replay test (Section 7.5).** `scripts/ops/replay_demo.sh` tests this: after a seek over a fixed window, raw silver grows and deduplicated silver stays the same. We ran it on 9 December 2026. The subscription was rewound 10 minutes, to 10:31:19 UTC. The script counted the rows published between 10:31:19 and 10:39:19 UTC; it leaves out the last 2 minutes so that rows still arriving do not distort the count. Before the seek, this window held 10,945 raw silver rows, 10,945 distinct event IDs and 10,945 deduplicated rows. After the seek, raw silver held 21,890 rows (+10,945): every message was delivered and written a second time. Distinct event IDs and deduplicated rows stayed at 10,945 (+0). All re-delivered rows had been written by the first check, 39 s after the seek, so the processor caught up in under 40 s. Over the whole rewound 10 minutes the replay wrote 13,345 copies (Section 7.3), so the processor handled at least about 340 messages/s on a warm instance. The test therefore passed: a replay changes no deduplicated count. Topic retention is the replay source. As a precaution, the script also switched on `retain-acked-messages` (7 days) on the subscription; `infra/setup.sh` now sets it too, and it adds an estimated USD 3.5 per month, shown separately in Table D1.

**Data-quality checks (Section 8.3).** The nine checks in `sql/05_data_quality.sql` (no empty ids; raw duplicates under 1%; no duplicates after dedup; no event times in the future; no absurd gap between event time and ingest time; consistent byte counts; no canaries; newest row under 10 minutes old; silver not larger than bronze in the last hour) gave this result on 9 December 2026: **all nine checks passed, with 0 failing rows**. The checks covered about 1,795,000 silver rows (24 hours up to 10:39 UTC); the bronze-vs-silver check covered the 81,574 rows of the last hour. We ran the checks again at 10:48 UTC, after the replay test, and all nine still passed. The raw-duplicate check then counted 13,345 duplicates among 1,809,827 rows, below its 1% limit.

**Headroom (backlog-drain test).** `scripts/ops/backlog_test.sh` pauses the processor for 10 minutes so a backlog builds up, then resumes it and records Pub/Sub's backlog metrics every 30 s [37]. We ran it on 9 December 2026. The processor was paused from 10:57:23 to 11:08:01 UTC (10.6 min), and the backlog peaked at 14,878 messages. Pub/Sub's metrics showed it drained (oldest unacked message ≤ 60 s) at 11:11:00 UTC, 179 s after the restart. These metrics are sampled only every 60 s and appear with up to 2 minutes delay, so we also counted the rows the processor received in each second (`ingest_ts`). This gives the real curve (Table 3). The new instance received its first messages at 11:07:51 UTC, a few seconds before the script's restart command returned. By 11:08:36 UTC it had received 17,245 rows, the backlog plus the live stream, and from then on it settled at the live rate of about 25 rows/s. **The catch-up therefore took about 45 s, not 179 s**, at about 375 rows/s on average and up to 1,392 rows in a single second. Flow control allows at most 1,000 messages in progress, so at least about 350 rows/s were also written to BigQuery. One processor instance thus handled about **18×** the mean live rate (20.8/s) and about **9×** the busiest minute (42/s) in this configuration. The Cloud Run metrics chart for 8–9 December 2026 shows the processor's CPU utilisation (1 vCPU). It was about 5% under normal load and peaked at only about 20% while the processor cleared the backlog. Memory stayed between 20% and 25% of 512 MiB. So CPU was not the limit during catch-up. The catch-up rate was most likely limited by the round trips to BigQuery and by flow control (at most 1,000 unacknowledged messages).

## Appendix D. Cost model

*Author: Chandana*

The cost model is an **estimate** at Google Cloud list prices for Frankfurt (`europe-west3`). The prices were read from the official pricing pages on 8 December 2026 [17], [16], [12], [38]. All values are in USD. They are not billed amounts.

**Assumptions.** 730 hours per month (2,628,000 s). 15 events/s, so about 39.4 million events per month. 1.5 KiB of raw JSON per event (our sample averages about 1.4 KB), so bronze grows by about 56 GiB per month. Silver rows are billed at the 1 KB minimum per streamed row. The producer and processor each run one always-on instance with 1 vCPU and 0.5 GiB. The dashboard is active about 20 hours per month. The history job runs once a day for 10 minutes at the 12-DCU minimum. The mean rate we later measured was 20.8 events/s (Section 8.3). The data-dependent items scale linearly, so at that rate they would cost about USD 6 more per month. The fixed compute cost does not change.

Table D1 shows the model; Table D2 shows the effect of our main cost decisions.

**Table D1. Estimated monthly cost (USD, list price, estimates; 1x = the planned 15 ev/s).**

| Component | Formula | 1x (15 ev/s) | 10x (150 ev/s) | 100x (1,500 ev/s) |
|---|---|---|---|---|
| Cloud Run producer + processor (always on) | n × 2,628,000 s × (1 × 0.0000216 + 0.5 × 0.0000024) = n × 59.92, minus about 5.22 free tier | **114.6** (n = 2) | about 175 (n = 3: one producer and two processors, the second for redundancy; one processor caught up at about 375 ev/s in our test, Section 8.3, so n = 2 at about 115 may be enough) | about 355 (n ≈ 6, assumed) |
| Dashboard (scale to zero) | active seconds × (0.0000336 + 1 × 0.0000035) | about 0 (free tier) | about 0 | about 0 |
| Pub/Sub throughput | (publish GiB + delivery GiB − 10) / 1024 × 40 | **4.02** | 43.7 | 440 |
| Pub/Sub topic retention (7 days) | (7 / 30.4) × monthly GiB × 0.27 | **3.51** | 35.1 | 351 |
| *Extra, not in the totals: retained acked messages (7 days, switched on for the replay test)* | *same as topic retention (estimate)* | *about 3.5* | *about 35* | *about 350* |
| BigQuery streaming inserts (legacy) | (bronze MiB + silver MiB) / 200 × 0.013 | **6.25** | 62.5 | 625 |
| *Alternative: Storage Write API* | max(0, GiB − 2,048) × 0.0325 | *0* | *0* | *about 239* |
| BigQuery storage (first month) | (GiB − 10) × 0.023 | **1.32** | about 15 | about 155 |
| BigQuery queries | max(0, TiB scanned − 1) × 8.125 | **0** (pruned queries) | 0–30 | depends on design |
| Spark serverless (Dataproc, daily run) | 12 DCU × (10/60) h × 30 × 0.077307 | **4.64** | about 10 | about 50 |
| Artifact Registry + Cloud Build | free tiers | about 0 | about 0 | about 0 |
| **Total (estimate)** | | **about 134** | **about 340–370** | **about 2,000+** (about 1,600 with the Write API) |

**Table D2. Cost decisions and their effect (estimates).**

| Decision | Without it | With it | Effect |
|---|---|---|---|
| Dashboard scales to zero | Always-on 1 vCPU / 1 GiB: about 63/month | About 0 | About 99% saved |
| History job on Dataproc Serverless | The same 12 DCU running 24/7: about 677/month (proxy) | About 4.64/month if run daily | About 99% saved |
| Bronze partitions expire after 30 days | About 677 GiB after 12 months | About 56 GiB, steady | Storage stays flat |
| Partitioned, clustered silver and time-filtered views | Full scans | Only recent partitions | About 22 MiB per query on average (4.27 GiB billed for 197 query jobs over 7 days, up to 9 Dec 2026); we did not build an unpartitioned copy to compare against |
| `teardown.sh` when idle | About 4.4/day | About 0.1/day (storage only) | Data kept |

