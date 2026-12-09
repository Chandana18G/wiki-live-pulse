# Wikipedia Live Pulse: Real-Time Analytics of Wikipedia Edits on Google Cloud

**Course:** Cloud Computing and Data Architectures
**Team:** Chandana, Dinesh
**Repository:** https://github.com/Chandana18G/wiki-live-pulse
**Date:** December 2026

> Note on numbers. Every value marked **[MEASURE: ...]** still has to be filled in from the live system. Cost figures in this report are estimates at Google Cloud list prices, not billed amounts. They are labelled as estimates wherever they appear.

---

## Abstract

*Authors: both*

Wikipedia is edited all the time, by people and by bots. Wikimedia publishes every change as a public event stream. We built **Wikipedia Live Pulse**, a cloud pipeline that turns this stream into a live dashboard. It answers three questions. How much is Wikipedia being edited right now? What share of the edits come from bots? When does edit activity suddenly spike?

The system follows the Kappa architecture with a medallion data model. A Python producer on Cloud Run reads the Wikimedia EventStreams `recentchange` feed and publishes each edit to Pub/Sub. A Python processor on Cloud Run writes every event to BigQuery as a raw bronze row and a typed silver row. Gold views compute edits per minute, bot share, top pages and a z-score spike detector. A Streamlit dashboard on Cloud Run shows a Live tab and a History tab. A PySpark job on Dataproc Serverless builds the history tables. The producer, processor and dashboard are Docker containers. They run locally with Docker Compose and in the cloud on Cloud Run in `europe-west3`.

The pipeline is at-least-once end to end. Correctness comes from acknowledging messages only after BigQuery accepted them, from a dead-letter topic, and from deduplication on the Wikipedia event id. We estimate the running cost at about USD 134 per month at list price. About 85% of that is the two always-on Cloud Run workers. We discuss latency, throughput, duplicate rate, cost and scaling to 10x and 100x load, and we explain why we chose Kappa over Lambda, a pure warehouse or a data lake.

---

## 1. Introduction and goals

*Author: [Chandana/Dinesh — confirm]*

### 1.1 Motivation

Wikipedia and its sister projects receive many edits every second. Some come from people. Many come from bots that fix links, add structured data or revert vandalism [1], [2]. Earlier work has already used the public edit feeds to compare bot and human activity in real time [3]. We use the same kind of data, but our focus is the cloud data architecture behind such a monitor.

The edit stream is a good teaching case for cloud data engineering. It is public and free. It never stops. Its rate is high enough to need a real pipeline but low enough for a student budget. It also has the usual problems of streaming data: dropped connections, duplicate deliveries, test events and late arrivals.

### 1.2 Questions

The dashboard answers three questions:

1. **Volume.** How many edits happen per minute, right now and over the last 24 hours?
2. **Bots versus humans.** What share of the edits comes from bots, per minute, per hour and per wiki?
3. **Anomalies.** When does the edit rate rise far above its recent normal level?

### 1.3 Goals

We set the following goals for the system:

- **G1 Freshness.** A new edit should appear in BigQuery within seconds and on the dashboard within about one refresh interval (60 s).
- **G2 No data loss.** A crash of the processor or an outage of BigQuery must not lose edits.
- **G3 Correct counts.** Duplicate deliveries must not inflate the counts.
- **G4 Low cost.** The system must fit a small university budget and must be easy to switch off.
- **G5 Reproducible.** Every service runs in a Docker container, both locally and on Google Cloud, and the whole setup is scripted.
- **G6 Privacy.** User names must not reach the analysis tables.

### 1.4 Structure of the report

Section 2 describes the data source. Section 3 justifies the architecture. Section 4 shows the system design and Section 5 the implementation of each component. Section 6 describes the data model. Section 7 covers reliability and delivery semantics. Section 8 evaluates latency, throughput, duplicates, cost and scalability. Section 9 covers security. Section 10 lists limitations and future work. Section 11 shows who did what.

---

## 2. Data source: Wikimedia EventStreams

*Author: Chandana*

### 2.1 The stream

Wikimedia EventStreams is a public HTTP service. It sends events as server-sent events (SSE) over a long-lived HTTP connection [4], [5]. We read the `recentchange` stream at `https://stream.wikimedia.org/v2/stream/recentchange`. It contains every recent change on all public Wikimedia wikis: Wikipedia in all languages, Wikidata, Wikimedia Commons and others. No API key is needed. Wikimedia asks clients to send a descriptive User-Agent header [6], and our producer does so.

Each SSE message has an `id:` line and a `data:` line. The data is one JSON event that follows the `mediawiki/recentchange` schema [7]. Table 1 lists the fields we use.

**Table 1. Fields of the `recentchange` event used by the pipeline.**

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

The 50 real events in `data/sample/sample_events.jsonl` average about 1.4 KB of JSON each. The cost model in Section 8.4 uses a similar size.

### 2.2 Properties that shape the design

The Wikimedia documentation states several facts that directly shaped our producer [4]:

- **Connections are closed after about 15 minutes.** A client must reconnect.
- **Clients can resume.** A client can send the `Last-Event-ID` header with the id of the last message it saw. The server then continues from that point. The stream keeps history for roughly 7 to 31 days, depending on the stream.
- **Canary events.** Wikimedia injects test events with `meta.domain == "canary"`. Consumers should discard them.
- **No server-side filtering.** The client receives all event types and must filter itself.

The documentation does not state a delivery guarantee. We therefore assume that a reconnect may deliver an event twice. This is our own inference, and it is one reason why we deduplicate on `meta.id` (Section 7).

The rate seen on the live dashboard in early December 2026 was roughly 15 edits per second. The exact rate over the measurement window is **[MEASURE: mean and peak edits/s over the measurement window, from sql/06_evaluation.sql]**.

---

## 3. Architecture choice and justification

*Author: [Chandana/Dinesh — confirm]*

### 3.1 Candidate architectures

We compared four common designs for analytical data platforms.

**Lambda architecture.** Marz proposed two paths [8], [9]. A batch layer recomputes views over the full, immutable dataset. A speed layer covers recent data with incremental results. A serving layer merges both. Batch results later overwrite the speed-layer results.

**Kappa architecture.** Kreps argued that one stream-processing path is enough if the input is kept in a replayable log [10]. To reprocess, you replay the log through new code into a new output table and then switch over. Kreps named this the Kappa architecture. The log idea comes from systems like Kafka, a partitioned, append-only log with pull-based consumers [11]. In our design, Pub/Sub with message retention plays the role of the log.

**Pure data warehouse (batch loading).** Events are written to files and loaded into the warehouse on a schedule, for example every 5 to 15 minutes or once a day. BigQuery batch loads are free on the shared slot pool [12]. The price is freshness: data is only as new as the last load.

**Data lake.** Raw files are kept in object storage (for example Cloud Storage) and processed with engines such as Spark [13]. Lakehouse designs add transactional tables on top of the files [14], [15]. A lake is cheap for very large, varied raw data. It needs extra work to give fast SQL and live views.

### 3.2 Comparison

Table 2 compares the four options for our workload: one append-only stream of about 15 events per second (about 39 million events and about 56 GiB of raw JSON per month, estimated), with a live dashboard as the main consumer. The cost values are estimates from the cost model in Section 8.4 at Frankfurt list prices [12], [16], [17].

**Table 2. Comparison of candidate architectures for Wikipedia Live Pulse (cost values are estimates).**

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

The medallion pattern organises data in three layers: bronze (raw), silver (cleaned and conformed) and gold (business-level aggregates) [19]. The pattern comes from the lakehouse world [14], [15]. We apply it inside a warehouse engine, BigQuery, instead of on Parquet or Delta files.

This choice rests on cost, scalability and performance:

- **Cost.** At about 56 GiB of raw JSON per month, BigQuery active storage costs about USD 1.3 per month (estimate) [12]. A separate lake in Cloud Storage would not save meaningful money at this size. Bronze inside BigQuery already acts as our "lake" layer: it keeps the full raw JSON, so new upstream fields are never lost.
- **Performance.** BigQuery is built on Dremel. It stores data in columns and runs SQL over large tables in seconds [20], [21]. Partitioning and clustering cut the bytes each query reads [22], [23].
- **Scalability.** BigQuery separates storage and compute and is serverless [21]. We do not size or manage a cluster.
- **Simplicity.** Gold is a set of SQL views. The dashboard reads small, precomputed results. Spike detection lives in SQL, so the processor stays stateless.

### 3.5 Why serverless services

The NIST definition of cloud computing lists on-demand self-service, rapid elasticity and measured service among the essential characteristics [24]. We picked services that match them. Container management at Google grew from Borg to Kubernetes [25]. Cloud Run offers containers as a fully managed service, so we run our images without managing servers or clusters [26]. Pub/Sub and BigQuery are also fully managed. Dataproc Serverless runs a Spark job without a cluster and charges only while the job runs [27]. Google now documents this product as "Managed Service for Apache Spark (serverless)". We keep the older name Dataproc Serverless because our scripts use the `gcloud dataproc batches` command.

We also considered Dataflow. Dataflow implements the Dataflow Model, the natural choice for stateful stream processing with windows and watermarks [28]. Our per-event work is stateless, and all windowing happens in BigQuery SQL. In our assessment, a streaming Dataflow job would add a second always-running set of workers without a clear benefit at 15 events per second. Dataflow remains the scale-up path: its at-least-once streaming mode fits sinks with downstream deduplication, like ours [29].

---

## 4. System design

*Author: [Chandana/Dinesh — confirm]*

### 4.1 Overview

Figure 1 shows the architecture. Data flows from left to right through five stages: source, ingestion, messaging, processing and storage, and presentation. A batch job reads from silver and writes two history tables.

![Architecture](../architecture/architecture.png)

**Figure 1. Architecture of Wikipedia Live Pulse on Google Cloud (region `europe-west3`).**

Figure 2 shows the same architecture as a Mermaid diagram, with the main settings on each element.

```mermaid
flowchart LR
    subgraph SRC["Wikimedia"]
        ES["EventStreams<br/>recentchange (SSE)"]
    end

    subgraph GCP["Google Cloud, europe-west3"]
        P["producer<br/>Cloud Run, Python<br/>min = max = 1, CPU always on"]
        T[("Pub/Sub topic<br/>wiki-edits<br/>7-day retention")]
        S["subscription<br/>wiki-edits-processor<br/>ack deadline 60 s"]
        DLQ[("dead-letter topic<br/>wiki-edits-dlq<br/>after 15 attempts")]
        PR["processor<br/>Cloud Run, Python<br/>ack after write"]

        subgraph BQ["BigQuery dataset wiki"]
            B[("bronze_events<br/>raw JSON, 30 days")]
            SV[("silver_edits<br/>partitioned by DATE(ts)<br/>clustered by wiki, is_bot")]
            DD["silver_edits_dedup<br/>(view)"]
            G["gold views<br/>edits_per_minute, bot_share_hourly,<br/>top_pages_1h, spikes (z > 3)"]
            H[("gold_hourly_history<br/>gold_wiki_daily")]
        end

        SP["history job<br/>PySpark on<br/>Dataproc Serverless"]
        D["dashboard<br/>Streamlit on Cloud Run<br/>Live + History tabs"]
    end

    U(["Browser"])

    ES -- "SSE, Last-Event-ID resume" --> P
    P -- "publish JSON + attributes" --> T
    T --> S
    S -- "StreamingPull" --> PR
    S -. "after 15 failed deliveries" .-> DLQ
    PR -- "insertAll, insertId = event id" --> B
    PR -- "insertAll, insertId = event id" --> SV
    SV --> DD --> G
    SV -- "Storage Read API" --> SP
    SP -- "overwrite" --> H
    G -- "SQL, cached 60 s" --> D
    H -- "SQL, cached 10 min" --> D
    D --> U
```

**Figure 2. Data flow with key settings (Mermaid source).**

### 4.2 Components and responsibilities

**Table 3. Components.**

| Component | Technology | Responsibility | Scaling |
|---|---|---|---|
| producer | Python 3.12, Docker, Cloud Run service | Read SSE, keep edits, drop canaries, publish to Pub/Sub | Exactly one instance (one SSE connection) |
| Pub/Sub | Topic `wiki-edits`, subscription `wiki-edits-processor`, DLQ `wiki-edits-dlq` | Durable, replayable event log; buffer between producer and processor | Managed |
| processor | Python 3.12, Docker, Cloud Run service | Pull messages, build bronze and silver rows, write to BigQuery in batches, ack after write | One instance today; stateless, so it can scale out |
| BigQuery | Dataset `wiki` | Bronze, silver and gold layers; spike detection in SQL | Managed, serverless |
| history job | PySpark on Dataproc Serverless (runtime 2.2) | Build history tables from silver | On demand |
| dashboard | Streamlit, Altair, Docker, Cloud Run | Live and History tabs | 0 to 2 instances |

### 4.3 Design principles

- **One processing path.** All data enters through the stream. There is no second ingestion route.
- **Decoupling through a log.** Pub/Sub separates the producer from the processor. If the processor stops, messages wait in the subscription. If BigQuery is slow, the producer is not affected.
- **Stateless workers.** The processor keeps no state between batches. All aggregation, including spike detection, happens in BigQuery.
- **Event time, not processing time.** Gold views group by `ts`, the time of the edit at Wikipedia. Processing time is stored separately so we can measure delay [28].
- **Same containers everywhere.** The same Dockerfiles run on a laptop with Docker Compose and on Cloud Run.

---

## 5. Implementation

This section describes each component. File paths refer to the repository.

### 5.1 Producer (`producer/producer.py`)

*Author: Chandana*

The producer is a single Python process with four parts.

**Stream reader.** `read_stream()` opens the SSE endpoint with the `requests` library (`stream=True`). It sets a connect timeout of 10 s and a read timeout of 60 s. If no data arrives for a minute, the read fails and the producer reconnects. The function parses the SSE format line by line. An `id:` line sets the event id. `data:` lines are collected. A blank line ends one message, which is then parsed as JSON. Malformed JSON is logged and skipped.

**Resume with Last-Event-ID.** The main loop remembers the id of the last message. After a connection error it waits, then reconnects with the header `Last-Event-ID: <last id>`. The server continues from that position, so no events are skipped across the regular 15-minute disconnects [4]. The wait uses exponential backoff from 1 s up to 60 s and resets after the next successful event.

**Filter.** `wanted()` keeps only events with `type == "edit"`. It drops canary events (`meta.domain == "canary"`) and counts them in `skipped_canary`, as the Wikimedia documentation asks [4].

**Publisher.** The `Sink` class publishes each event as UTF-8 JSON to the topic `wiki-edits`. It also sets two message attributes, `wiki` and `bot`. Publishing is asynchronous, and a callback counts successes and failures. On shutdown (`SIGTERM` from Cloud Run or `docker stop`), `publisher.stop()` flushes pending messages.

**Health endpoint.** A Cloud Run service must listen on a port. The producer starts a tiny HTTP server on `$PORT` that returns its counters as JSON (published, failed, reconnects, skipped canaries).

**Modes.** `DRY_RUN=1` prints events instead of publishing, so the producer runs without any cloud account. `CREATE_TOPIC=1` creates the topic, which is useful with the local Pub/Sub emulator.

### 5.2 Processor (`processor/processor.py`, `processor/transform.py`)

*Author: Chandana*

**Pulling.** The processor uses a Pub/Sub StreamingPull subscriber on `wiki-edits-processor`. Flow control limits outstanding messages to `2 × BATCH_SIZE` (1,000 by default), so memory stays bounded during a backlog.

**Transformation.** For every message, `transform.py` builds two rows:

- `to_bronze()` keeps the raw event: `event_id`, `ingest_ts` and the full JSON `payload`.
- `to_silver()` builds one typed row, but only for real edits that have an id. It returns `None` for non-edits, canaries and events without `meta.id`. It computes `bytes_changed = length.new − length.old` when both are integers. It takes event time from `meta.dt` and falls back to the epoch `timestamp`. It stores three timestamps: `ts` (event time), `publish_ts` (Pub/Sub publish time, set by the server) and `ingest_ts` (processor time). It does **not** copy the user name.

**Batching.** The `Batcher` collects rows and flushes when 500 rows are waiting or every 2 seconds, whichever comes first. A flush writes bronze and silver with `insert_rows_json` (BigQuery legacy streaming inserts). Each row gets `row_ids = event_id`. BigQuery uses this insertId for best-effort deduplication of repeats within about one minute [30].

**Ack after write, per message.** The processor acknowledges a message only after BigQuery has accepted its rows. With `skip_invalid_rows=True`, BigQuery stores the valid rows and reports only the bad ones. The processor maps each rejected row back to its message and nacks only that message. All other messages in the batch are acked. If the whole request fails (outage, permission error), every message in the batch is nacked. A message that is not valid JSON is acked and dropped, because it would never parse.

**Modes.** `SOURCE_FILE=...` reads a JSON Lines file instead of Pub/Sub. `DRY_RUN=1` prints silver rows instead of writing to BigQuery. Together they let us test the full transformation on the sample data without the cloud.

### 5.3 BigQuery tables and gold SQL (`sql/`)

*Author: Dinesh (bronze/silver DDL: [Chandana/Dinesh — confirm])*

The SQL is split into four files:

- `01_create_tables.sql` creates the dataset `wiki` in `europe-west3` and the bronze and silver tables (Section 6).
- `02_gold_views.sql` creates the dedup view and the gold views.
- `03_history.sql` is a pure-SQL version of the PySpark history job. It writes the same two tables with the same columns, and it can run as a BigQuery scheduled query.
- `04_migrations.sql` holds additive schema changes, for example the `publish_ts` column. `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` makes it safe to run many times. `deploy.sh` runs it before every processor deploy, so BigQuery never rejects rows that carry a new column.

All gold views filter on `ts`. BigQuery can then skip old partitions, which keeps each dashboard query small [22].

### 5.4 Spike detection (`gold_spikes` view)

*Author: Chandana*

A spike is a minute with far more edits than usual. We use a z-score against a moving baseline:

z(t) = (x(t) − μ(t)) / σ(t)

Here x(t) is the number of edits in minute t. μ(t) and σ(t) are the mean and the standard deviation of edits per minute over the 60 minutes *before* t. A minute is a spike when z > 3.

In SQL the baseline is a window over `gold_edits_per_minute`:

```sql
WINDOW w AS (ORDER BY UNIX_SECONDS(minute)
             RANGE BETWEEN 3600 PRECEDING AND 60 PRECEDING)
```

`RANGE` on seconds, rather than `ROWS`, means that a missing minute does not shift the window. The current minute is not part of its own baseline. `SAFE_DIVIDE` returns NULL when σ is zero, and `COALESCE(... > 3, FALSE)` turns that into "no spike".

Two design choices matter:

- **Stateless processor.** Detection is a SQL view, so the processor holds no counters. Several processor instances could run side by side without sharing state.
- **Incomplete minutes.** The current minute is still filling, so its count is too low. Its z-score is negative, so it can never be a false spike. The dashboard also drops this minute from its charts and KPIs (`complete_minutes()` in `dashboard/data.py`).

If counts were normally distributed, z > 3 would fire on about 0.135% of minutes, about 2 minutes per day. Edit counts are bursty, because bots often edit in large batches, so we expect more. The observed number is **[MEASURE: number of minutes with is_spike = TRUE over the measurement window, and how many were bot batches vs. other causes (manual check)]**.

The dashboard's demo mode uses a pandas version of the same rule (`_score_spikes()`), and a unit test checks that its spikes fall where expected.

### 5.5 Dashboard (`dashboard/app.py`, `dashboard/data.py`)

*Author: Dinesh*

The dashboard is a Streamlit app with two tabs.

- **Live tab.** KPIs (edits in the last full minute, edits per second, bot share, spikes in 24 hours). A chart of edits per minute for the last 60 minutes, split into bots and humans, with spike markers. A bots-versus-humans donut. Bot share per hour for 24 hours. The top 10 articles of the last hour with links to the pages.
- **History tab.** Edits per hour and bot share per hour over up to 30 days, the average daily rhythm by UTC hour, and the top wikis by edits. It reads the two history tables.

`data.py` hides the data source behind one interface. Every function returns a pandas DataFrame with a fixed column contract. In BigQuery mode it reads only the small gold views and tables, always with explicit columns. In demo mode (`DEMO_MODE=1`) it generates seeded, realistic data, so the app runs without any cloud account. Live queries are cached for 60 s and history queries for 10 minutes (`st.cache_data`). This caps the number of BigQuery queries no matter how many people open the page. All time axes use UTC and a 24-hour clock.

### 5.6 History job (`batch/history_job.py`, `batch/run_history.sh`)

*Author: [Chandana/Dinesh — confirm]*

The history job answers the question "what happened over the last weeks?". It is a PySpark program [13], [31] that runs on Dataproc Serverless.

1. **Read.** It reads `silver_edits` with the Spark BigQuery connector. A filter `ts >= <start of day, N days ago>` is pushed down to the BigQuery Storage Read API, so only the last N daily partitions are read (default 30). It also drops canary rows and selects only five columns.
2. **Deduplicate.** It keeps one row per `event_id`, the copy with the earliest `ingest_ts`. This is the same rule as the `silver_edits_dedup` view.
3. **Aggregate.** It builds `gold_hourly_history` (date, hour, edits, bot edits, bot share) and `gold_wiki_daily` (date, wiki, edits, bot share). The Spark session time zone is set to UTC.
4. **Write.** It overwrites both tables through the connector's indirect write: Spark writes files to a temporary Cloud Storage bucket, then BigQuery loads them.

`run_history.sh` submits the job with `gcloud dataproc batches submit pyspark` and pins runtime version 2.2. That runtime ships the BigQuery connector, so no extra jars are needed. There is no cluster to create, size or delete. Google starts executors for this one job and removes them afterwards, and billing covers only the run time [27].

The transformation functions take and return DataFrames. This lets `tests/test_history_job.py` test them with a local Spark session.

### 5.7 Containers and deployment (`*/Dockerfile`, `docker-compose.yml`, `infra/`)

*Author: Dinesh*

**Docker images.** The producer, processor and dashboard each have a Dockerfile based on `python:3.12-slim` [32]. Dependencies are installed in an earlier layer than the code, so a code change rebuilds quickly. Each image runs as a non-root user (`appuser`). `PYTHONUNBUFFERED=1` sends logs straight to Cloud Logging.

**Local run.** `docker compose up --build` starts four containers on a laptop: the Pub/Sub emulator, the producer (publishing real Wikipedia events into the emulator), a `peek` subscriber that prints each message, and the dashboard in demo mode on port 8501. Nothing in this stack talks to Google Cloud. The processor is not part of the compose file because it needs BigQuery; it runs locally with `DRY_RUN=1` and `SOURCE_FILE`.

**Cloud deployment.** Deployment is scripted in three bash files:

- `infra/setup.sh` (run once, safe to re-run) enables the APIs and creates the topic, the subscription, the dead-letter topic and its inspect subscription, the BigQuery dataset, tables and views, the Artifact Registry repository, one service account per component with its roles, and the temp bucket for the history job. It also enables Private Google Access on the default subnet, which Dataproc Serverless needs.
- `infra/deploy.sh` builds each image with Cloud Build (no local Docker needed), pushes it to Artifact Registry with a timestamp tag, and deploys it to Cloud Run. The producer and processor are deployed as workers: `--no-cpu-throttling`, `--min-instances 1`, `--max-instances 1`, 1 vCPU, 512 MiB and no public access. A long-running SSE or StreamingPull loop works outside HTTP requests, so it needs CPU that is always allocated (instance-based billing) [33]. The dashboard is request-driven: CPU only during requests, 0 to 2 instances, 1 GiB, session affinity, and a 3,600 s timeout for Streamlit's websocket.
- `infra/teardown.sh` deletes the three Cloud Run services and keeps all data. This is our main cost switch.

We ran all scripts from Google Cloud Shell, so no local installs were needed.

### 5.8 Tests and continuous integration (`tests/`, `.github/workflows/tests.yml`)

*Author: [Chandana/Dinesh — confirm]*

The repository has 30 unit tests in five files (Table 4).

**Table 4. Unit tests.**

| File | Tests | What they check |
|---|---|---|
| `test_transform.py` | 6 | Every sample edit becomes a valid silver row; bytes changed; skipped non-edits; missing length; epoch fallback; bronze keeps the raw JSON |
| `test_processor.py` | 8 | Ack only after a successful write; nack on failure; malformed messages acked and dropped; non-edits go to bronze only; flush when full; only the rejected row is nacked; publish time stored as UTC; canaries go to bronze only |
| `test_producer.py` | 3 | Edits kept; non-edits dropped; canaries dropped and counted |
| `test_dashboard.py` | 8 | Demo mode imports no cloud library; column contracts; plausible rates; spikes in the live window; KPIs; page links |
| `test_history_job.py` | 5 | Dedup keeps the earliest copy; hourly and daily counts; output types; start-of-day cutoff |

GitHub Actions runs `pytest` with Python 3.12 on every push and pull request to `main`. It installs Java 17 and PySpark 3.5, so all tests run there, including the PySpark history-job tests. CI has no Google Cloud credentials; it only tests code.

---

## 6. Data model

### 6.1 Bronze and silver

*Author: Chandana (the processor writes these tables; DDL: [Chandana/Dinesh — confirm])*

**Table 5. Bronze and silver tables.**

| Table | Partitioning / clustering | Retention | Columns |
|---|---|---|---|
| `wiki.bronze_events` | Partitioned by `DATE(ingest_ts)` | Partitions expire after 30 days | `event_id`, `ingest_ts`, `payload` (raw JSON string) |
| `wiki.silver_edits` | Partitioned by `DATE(ts)`, clustered by `wiki`, `is_bot` | No expiry | `event_id`, `ts`, `wiki`, `domain`, `title`, `namespace`, `is_bot`, `is_minor`, `length_old`, `length_new`, `bytes_changed`, `revision_new`, `publish_ts`, `ingest_ts` |

**Bronze** stores every event exactly as received, including the non-edits that silver skips. It is the source for rebuilding silver with new logic. It also protects us against upstream schema changes: a new field in the Wikimedia JSON is kept in bronze even if silver ignores it. Partitions expire after 30 days to cap storage.

**Silver** has one typed row per edit. It is partitioned by event date because almost every query filters on recent event time. It is clustered by `wiki` and `is_bot` because the gold views group and filter on these columns [22], [23]. Silver contains no user names (data minimisation, Section 9).

**Deduplicated silver.** `wiki.silver_edits_dedup` is a view. It keeps one row per `event_id` (the earliest `ingest_ts`) using `ROW_NUMBER()`. It only looks at the last 2 days, which is all the live gold views need. It also removes canary rows written before the producer started to filter them.

### 6.2 Gold

*Author: Dinesh (`gold_spikes`: Chandana)*

**Table 6. Gold views and tables.**

| Object | Type | Grain | Columns | Used by |
|---|---|---|---|---|
| `gold_edits_per_minute` | View | Minute, last 24 h | `minute`, `edits`, `bot_edits`, `human_edits` | Live chart, KPIs |
| `gold_bot_share_hourly` | View | Hour, last 24 h | `hour`, `edits`, `bot_share_pct` | Live chart |
| `gold_top_pages_1h` | View | Page, last hour, articles only (namespace 0) | `wiki`, `title`, `edits`, `bot_edits`, `net_bytes` | Top-10 table |
| `gold_spikes` | View | Minute | `minute`, `edits`, `mean_prev_60`, `z_score`, `is_spike` | Spike markers, KPI |
| `gold_hourly_history` | Table (batch) | UTC date and hour | `date`, `hour`, `edits`, `bot_edits`, `bot_share_pct` | History tab |
| `gold_wiki_daily` | Table (batch) | UTC date and wiki | `date`, `wiki`, `edits`, `bot_share_pct` | History tab |

The live gold objects are **views**, not tables. They are always up to date and need no scheduler. Because they read only recent partitions, each query stays small. The history objects are **tables**, because they cover up to 30 days and the dashboard should not rescan that much data on every refresh.

`dashboard/data.py` holds the column contract for all six objects. The dashboard tests and the history-job tests check it, so the SQL, the PySpark job and the dashboard cannot drift apart silently.

---

## 7. Reliability and delivery semantics

*Author: Chandana*

### 7.1 The guarantee: at-least-once, with idempotent reads

Our pipeline is **at-least-once end to end**. It does not claim exactly-once. Correct counts come from deduplication on the Wikipedia event id. This is the standard pattern of at-least-once delivery plus idempotent processing [34].

Pub/Sub delivers at-least-once by default. Its documentation says that a message may be delivered more than once, and may even be redelivered after a successful acknowledgement [35]. Duplicates can enter our system in three places:

1. **Producer reconnect.** After a resume with Last-Event-ID, an event may be sent again. It gets a new Pub/Sub message id but keeps its Wikipedia `meta.id`.
2. **Crash between write and ack.** If the processor stops after BigQuery stored a batch but before the acks reach Pub/Sub, the messages are redelivered and written again.
3. **Ack deadline expiry.** If a batch takes longer than the 60 s ack deadline, Pub/Sub may redeliver it.

### 7.2 No loss: ack after write

The processor acks a message only after BigQuery has stored its rows (Section 5.2). If the processor crashes, unacked messages stay in the subscription and are delivered again. If BigQuery rejects a single row, only that message is nacked. The subscription retains unacked messages for 7 days, so the processor could be down for days without losing data. Unit tests check that acks happen only after a successful write and that a failed write leads to nacks.

### 7.3 No double counting: two dedup layers

- **insertId.** Each row is inserted with `row_ids = event_id`. BigQuery drops a repeat with the same id, but only on a best-effort basis and only for about one minute. Google says this should not be relied on to guarantee that there are no duplicates [30].
- **Dedup on read.** The real guarantee comes from the read side. `silver_edits_dedup` keeps one row per `event_id`. The PySpark job and `03_history.sql` apply the same rule. Every gold object reads deduplicated data.

We deduplicate on the Wikipedia event id and not on the Pub/Sub message id, because only the event id stays the same when the producer publishes an event again.

The measured duplicate rate is **[MEASURE: duplicate rate in silver_edits = 1 − COUNT(DISTINCT event_id)/COUNT(*) over the measurement window, from sql/06_evaluation.sql]**, against 0 in `silver_edits_dedup` by construction.

### 7.4 Poison messages: dead-letter topic

A message that fails again and again must not be retried forever. `setup.sh` configures the subscription with the dead-letter topic `wiki-edits-dlq` and **15 maximum delivery attempts** [36]. Retries back off from 10 s to 600 s. The Pub/Sub service agent gets the publisher role on the dead-letter topic and the subscriber role on the main subscription, which Pub/Sub needs to forward messages.

We chose 15 attempts on purpose. When BigQuery is down, *healthy* messages are nacked too. With backoff up to 10 minutes, 15 attempts cover an outage of roughly 1.5 to 2 hours before healthy messages would be dead-lettered (our estimate from the retry settings). Dead letters stay in the subscription `wiki-edits-dlq-inspect` for 7 days. After the cause is fixed they can be republished to `wiki-edits`.

Dead-lettered messages during the measurement window: **[MEASURE: subscription/dead_letter_message_count over the window, from Cloud Monitoring]**.

### 7.5 Replay

There are two replay paths, in line with the Kappa idea [10]:

- **Pub/Sub seek.** The topic keeps messages for 7 days. `gcloud pubsub subscriptions seek wiki-edits-processor --time=<T>` makes the subscription deliver the retained messages published after time T again [18]. The processor writes them again, and dedup removes the copies.
- **Rebuild from bronze.** Bronze holds every raw event for 30 days. Silver could be rebuilt from bronze with SQL if the silver logic changes.

An idempotency test shows the effect: after a seek over a fixed window, raw silver grows and deduplicated silver stays the same. Result: **[MEASURE: seek-replay test — row counts in silver_edits and silver_edits_dedup for the replayed window, before and after the seek, and the drain time]**.

### 7.6 Failure modes

**Table 7. Failure modes and how the system reacts.**

| Failure | What happens | Data lost? |
|---|---|---|
| SSE connection drops (about every 15 min) | Producer reconnects with Last-Event-ID, backoff 1–60 s | No (possible duplicates, removed by dedup) |
| Producer container restarts | The in-memory last id is lost; the producer reconnects at the live position | Edits during the restart gap can be missed (Section 10) |
| Processor crashes | Unacked messages are redelivered | No |
| BigQuery outage | Whole batch nacked; retried with backoff; after 15 attempts moved to the DLQ | No (DLQ can be replayed) |
| One invalid row | Only that message is nacked; after 15 attempts it goes to the DLQ | No |
| Malformed JSON message | Acked and dropped, counted as skipped | Yes, by design (it can never be parsed) |
| Canary test event | Dropped by the producer; silver and gold also filter it | Intended |
| Dashboard instance stops | The next request starts a new instance | No (read-only) |

### 7.7 Late and out-of-order events

Gold views group by event time `ts`, so an event that arrives late still lands in the correct minute [28]. Message order does not matter, so we did not enable Pub/Sub message ordering. The most recent minutes can still grow while late events arrive. The share of events that arrive more than 2 minutes after their event time is **[MEASURE: share of silver rows with ingest_ts − ts > 120 s, from sql/06_evaluation.sql]**.

---

## 8. Evaluation

*Author: [Chandana/Dinesh — confirm] (suggested split: 8.1–8.3 Chandana, 8.4–8.5 Dinesh)*

### 8.1 Method

We measure on the deployed system. Measurement window: **[MEASURE: start and end date/time (UTC) of the measurement window]**. All evaluation SQL is collected in `sql/06_evaluation.sql`. The queries filter on `ts`, so they read only the partitions of the window.

Each silver row has three timestamps: `ts` (event time at Wikipedia), `publish_ts` (Pub/Sub publish time, set by the Pub/Sub server) and `ingest_ts` (processor time just before the write). Latency percentiles use `APPROX_QUANTILES` on the first copy of each event (`silver_edits_dedup`). `publish_ts` exists only for rows written after the column was added. Older rows have NULL there and are left out of the per-stage split.

**Threats to validity.**

- `ts` is set by Wikimedia's servers. Clock differences between Wikimedia and Google, and buffering inside EventStreams, fall into the "source → Pub/Sub" stage.
- `ingest_ts` is taken before the BigQuery insert. The insert itself, and the time until rows are visible to queries, are not included.
- Wikipedia traffic changes with the time of day and the day of the week. A short window may not be typical.
- The dashboard cache (60 s) adds to the delay a user sees.

### 8.2 Latency

**Table 8. Latency in milliseconds over the measurement window.**

| Measure | p50 | p95 | p99 |
|---|---|---|---|
| End to end: `ingest_ts − ts` | **[MEASURE: p50 end-to-end latency from sql/06_evaluation.sql]** | **[MEASURE: p95 end-to-end latency from sql/06_evaluation.sql]** | **[MEASURE: p99 end-to-end latency from sql/06_evaluation.sql]** |
| Source → Pub/Sub: `publish_ts − ts` | **[MEASURE: p50 source-to-Pub/Sub latency from sql/06_evaluation.sql]** | **[MEASURE: p95 source-to-Pub/Sub latency from sql/06_evaluation.sql]** | – |
| Pub/Sub → processor: `ingest_ts − publish_ts` | **[MEASURE: p50 Pub/Sub-to-processor latency from sql/06_evaluation.sql]** | **[MEASURE: p95 Pub/Sub-to-processor latency from sql/06_evaluation.sql]** | – |

Dashboard freshness, the age of the newest row when the page loads (`CURRENT_TIMESTAMP() − MAX(ingest_ts)`), is **[MEASURE: data age in seconds at dashboard load, from sql/06_evaluation.sql]**. A user sees this plus at most the 60 s cache.

**Expected behaviour.** The processor flushes at least every 2 s, so the Pub/Sub → processor stage should take a few seconds at most under normal load. Goal G1 is met if p95 end to end stays in the range of seconds. Interpretation: **[MEASURE: one-sentence interpretation once the numbers are in — is G1 met, and which stage dominates?]**

### 8.3 Throughput, duplicates and data quality

**Table 9. Throughput and data quality over the measurement window.**

| Measure | Value | Source |
|---|---|---|
| Mean edits per second | **[MEASURE: mean edits/s, from sql/06_evaluation.sql]** | silver, per minute |
| Peak edits in one minute | **[MEASURE: max edits per minute, from sql/06_evaluation.sql]** | `gold_edits_per_minute` |
| Duplicate rate in raw silver | **[MEASURE: duplicate rate in silver_edits, from sql/06_evaluation.sql]** | `silver_edits` |
| Duplicate rate after dedup | 0 (by construction) | `silver_edits_dedup` |
| Canary share in bronze before the filter | **[MEASURE: share of bronze rows with meta.domain = 'canary' before the producer fix]** | `bronze_events` |
| Published vs. acked messages | **[MEASURE: topic send_request_count vs. subscription ack_message_count over the window, from Cloud Monitoring]** | Cloud Monitoring |
| Dead-lettered messages | **[MEASURE: dead_letter_message_count over the window]** | Cloud Monitoring |
| Bot share, all wikis | **[MEASURE: bot share % over the window, and the 3 wikis with the most edits and their bot share]** | `gold_wiki_daily` |

The bot share covers all wikis, including Wikidata and Commons, where bots do much of the work. It should therefore not be compared directly with studies of English Wikipedia alone. Steiner used the same kind of feed and also separated Wikidata from the Wikipedias [3].

**Headroom (backlog-drain test).** To measure how much load one processor can handle, we pause consumption so a backlog builds up, then resume and record the number of unacked messages every minute [37]. The drain rate is (backlog at start − backlog at end) / elapsed time + live rate. Headroom is the drain rate divided by the live rate.

**Table 10. Backlog-drain results.**

| Processor instances | Drain rate (events/s) | Headroom vs. live rate | CPU at 1x |
|---|---|---|---|
| 1 | **[MEASURE: drain rate with 1 instance]** | **[MEASURE: headroom with 1 instance]** | **[MEASURE: processor CPU utilisation at normal load, Cloud Run metrics]** |
| 2 | **[MEASURE: drain rate with 2 instances]** | **[MEASURE: headroom with 2 instances]** | – |

### 8.4 Cost

The cost model below is an **estimate** at Google Cloud list prices for Frankfurt (`europe-west3`). The prices were read from the official pricing pages on 8 December 2026 [17], [16], [12], [38]. All values are in USD. They are not billed amounts.

**Assumptions.** 730 hours per month (2,628,000 s). 15 events/s, so about 39.4 million events per month. 1.5 KiB of raw JSON per event (our sample averages about 1.4 KB), so bronze grows by about 56 GiB per month. Silver rows are billed at the 1 KB minimum per streamed row. The producer and processor each run one always-on instance with 1 vCPU and 0.5 GiB. The dashboard is active about 20 hours per month. The history job runs once a day for 10 minutes at the 12-DCU minimum.

**Table 11. Estimated monthly cost (USD, list price, estimates).**

| Component | Formula | 1x (15 ev/s) | 10x (150 ev/s) | 100x (1,500 ev/s) |
|---|---|---|---|---|
| Cloud Run producer + processor (always on) | n × 2,628,000 s × (1 × 0.0000216 + 0.5 × 0.0000024) = n × 59.92, minus about 5.22 free tier | **114.6** (n = 2) | 115–175 (instances to be measured) | about 360 (n ≈ 6, assumed) |
| Dashboard (scale to zero) | active seconds × (0.0000336 + 1 × 0.0000035) | about 0 (free tier) | about 0 | about 0 |
| Pub/Sub throughput | (publish GiB + delivery GiB − 10) / 1024 × 40 | **4.02** | 43.7 | 440 |
| Pub/Sub topic retention (7 days) | (7 / 30.4) × monthly GiB × 0.27 | **3.51** | 35.1 | 351 |
| BigQuery streaming inserts (legacy) | (bronze MiB + silver MiB) / 200 × 0.013 | **6.25** | 62.5 | 625 |
| *Alternative: Storage Write API* | max(0, GiB − 2,048) × 0.0325 | *0* | *0* | *about 239* |
| BigQuery storage (first month) | (GiB − 10) × 0.023 | **1.32** | about 15 | about 155 |
| BigQuery queries | max(0, TiB scanned − 1) × 8.125 | **0** (pruned queries) | 0–30 | depends on design |
| Dataproc Serverless (daily run) | 12 DCU × (10/60) h × 30 × 0.077307 | **4.64** | about 10 | about 50 |
| Artifact Registry + Cloud Build | free tiers | about 0 | about 0 | about 0 |
| **Total (estimate)** | | **about 134** | **about 280–340** | **about 2,000+** (about 1,600 with the Write API) |

**Reading the table.**

- **Fixed compute, linear data.** At 1x the two always-on Cloud Run workers cost about USD 115 of about USD 134, or about 85%. This cost does not depend on the load. All data costs grow linearly with the load.
- **At 100x the picture flips.** Pub/Sub and BigQuery ingestion become about 80% of the bill. The cheapest lever is then the Storage Write API with its 2 TiB monthly free tier [12], [39].
- **Region.** Frankfurt is about 20% more expensive for Cloud Run than the cheapest regions. We stayed in the EU for data residency and for low latency to the team. The Cloud Run pricing page lists `europe-west3` among the lower-price regions, but its Frankfurt table shows USD 0.0000216 per vCPU-second. We used the table value.

**Table 12. Cost decisions and their effect (estimates).**

| Decision | Without it | With it | Effect |
|---|---|---|---|
| Dashboard scales to zero | Always-on 1 vCPU / 1 GiB: about 63/month | About 0 | About 99% saved |
| History job on Dataproc Serverless | The same 12 DCU running 24/7: about 677/month (proxy) | About 4.64/month if run daily | About 99% saved |
| Bronze partitions expire after 30 days | About 677 GiB after 12 months | About 56 GiB, steady | Storage stays flat |
| Partitioned, clustered silver and time-filtered views | Full scans | Only recent partitions | **[MEASURE: bytes processed per dashboard query, partitioned table vs. unpartitioned copy (bq --dry_run)]** |
| `teardown.sh` when idle | About 4.4/day | About 0 for compute | Data kept |

Actual billed cost for the deployment period: **[MEASURE: billed cost from Billing Reports for the deployment period, if visible on the course account]**.

### 8.5 Scalability to 10x and 100x

**Pub/Sub and BigQuery** are managed services that scale out on their own. At 100x the main constraint is cost, not capacity. We did not check the per-project quotas for Pub/Sub throughput and BigQuery streaming inserts, so we do not claim that 100x works without changes.

**Processor.** The processor is stateless and pulls from a shared subscription, so more instances can split the load. Today `deploy.sh` pins it to one instance. Scaling means raising `--max-instances` and measuring throughput per instance with the drain test (Section 8.3). If scaling is not linear, likely bottlenecks are the latency of each `insertAll` call and the Python global interpreter lock in a single process.

**Producer.** The producer cannot be scaled out by adding instances. Each instance would open its own SSE connection and publish every event again. This is acceptable because Wikipedia's global edit rate is bounded, and one process only parses and forwards JSON. At 10x, one producer is likely still enough; its CPU usage would confirm this. At 100x the stream itself would have to be split on the source side, for example per wiki.

**Dashboard.** It reads small gold views with a 60-second cache. Its load depends on the number of viewers, not on the edit rate.

**What would change at 100x.**

1. Move from legacy streaming inserts to the Storage Write API default stream (about USD 386 per month saved at 100x, estimate).
2. Consider a Pub/Sub BigQuery subscription for bronze, which writes raw messages without a processor.
3. Shorten topic retention if a shorter replay window is acceptable. Seven days of retention cost about USD 351 per month at 100x (estimate). Less retention weakens replay, so this is a Kappa trade-off.
4. Turn the live gold views into incrementally refreshed tables if scanning recent partitions on every refresh becomes too expensive.

---

## 9. Security and IAM

*Author: Dinesh*

### 9.1 Least privilege with one service account per component

`setup.sh` creates one service account per Cloud Run service. Each gets only the roles it needs (Table 13).

**Table 13. Service accounts and roles.**

| Service account | Role | Scope | Why |
|---|---|---|---|
| `wiki-producer` | `roles/pubsub.publisher` | Topic `wiki-edits` only | Publish events |
| `wiki-processor` | `roles/pubsub.subscriber` | Subscription `wiki-edits-processor` only | Pull and ack |
| `wiki-processor` | `roles/bigquery.dataEditor` | Project | Streaming inserts into bronze and silver |
| `wiki-dashboard` | `roles/bigquery.dataViewer`, `roles/bigquery.jobUser` | Project | Read gold, run queries |
| Pub/Sub service agent | `roles/pubsub.publisher` on the DLQ; `roles/pubsub.subscriber` on the subscription | Resource | Forward dead letters |
| Compute Engine default SA | Cloud Build builder, Dataproc worker, BigQuery data editor, job user, read session user | Project | Build images, run the history job |

The producer cannot read BigQuery. The dashboard cannot write anything. The processor cannot publish. A bug or a leaked token in one service therefore has a limited effect.

### 9.2 Network exposure

The producer and processor are deployed with `--no-allow-unauthenticated`, so their health endpoints are not public. Only the dashboard is public, so that the course can open it without a Google login. It is read-only and shows only aggregated gold data. We accept this as a stated trade-off for the demo.

### 9.3 Secrets and CI

The system has no secrets of its own. The Wikimedia stream needs no key. Cloud Run services use their attached service accounts, so there are no JSON key files in the code or the images. GitHub Actions only runs tests and has no Google Cloud credentials. Deployments run from Cloud Shell under the user's own login.

### 9.4 Containers

All images use the slim official Python base image and run as a non-root user. `.dockerignore` files keep local files out of the images.

### 9.5 Privacy

User names are personal data. They stay only in bronze, whose partitions expire after 30 days. Silver and gold contain no user names, because the analysis needs only the bot flag. This follows the data-minimisation principle of the GDPR.

### 9.6 Known gaps

- The processor's `bigquery.dataEditor` and the dashboard's `bigquery.dataViewer` are granted at project level. They could be narrowed to the `wiki` dataset.
- The history job and Cloud Build use the Compute Engine default service account with several project roles. A dedicated service account for the history job would be tighter.
- The producer's User-Agent names the project and links to its GitHub repository as the contact point, as Wikimedia's policy asks [6].

---

## 10. Limitations and future work

*Authors: both*

### 10.1 Limitations

1. **Legacy streaming inserts.** The processor uses `insertAll`. Google now recommends the Storage Write API for new projects [30], [39]. At 1x the cost difference is only about USD 6 per month (estimate), but it grows with load.
2. **Single producer.** One SSE connection is a single point of failure for ingestion. Cloud Run restarts the container, but the last event id is kept only in memory. After a restart the producer reconnects at the live position, and edits during the gap can be missed. Storing the last id, for example in a small table or in Cloud Storage, would close this gap.
3. **Workers on Cloud Run services.** The producer and processor are long-running loops that run as Cloud Run *services* with a health endpoint and always-on CPU. Cloud Run worker pools are designed for continuous background work such as pulling from Pub/Sub [40].
4. **Dedup horizon.** `silver_edits_dedup` looks back 2 days. A replay of older data would create duplicates outside the live view's window. The history job and `03_history.sql` dedup over their full 30-day window, so history stays correct.
5. **Simple spike detector.** A z-score against the previous hour is easy to explain, but it ignores the daily rhythm and assumes roughly normal counts. Bot batches are bursty, so some spikes are expected bot runs rather than news events.
6. **Bash instead of declarative infrastructure.** `setup.sh` is idempotent, but it is not Terraform. Drift between the scripts and the live project is not detected automatically.
7. **No monitoring dashboard or alerts in code.** Backlog, dead-letter count and instance metrics are read by hand in Cloud Monitoring [37].
8. **Short measurement window.** Our evaluation covers a short period in December 2026. Holidays and big news events may change the picture.
9. **Unverified quotas.** We did not check Pub/Sub and BigQuery quota limits for 100x load.

### 10.2 Future work

- **Storage Write API** default stream in the processor (cheaper, higher quota) [39].
- **Pub/Sub BigQuery subscription** for bronze. It writes raw messages straight to BigQuery and could replace part of the processor.
- **Worker pools** for the producer and processor, with backlog-based autoscaling for the processor [40].
- **Persist the last event id**, so the producer resumes exactly after a restart.
- **Better anomaly detection.** Compare each minute with the same time on previous days, and report spikes per wiki.
- **Data-quality checks** as SQL assertions on silver: no duplicates, no future timestamps, no empty hours.
- **Terraform** for Pub/Sub, BigQuery, service accounts and IAM.
- **Alerts** on the age of the oldest unacked message and on dead letters [37].

We decided **not** to build three things, on purpose:

- **Pub/Sub exactly-once delivery.** It works only for pull subscribers in the same region and adds latency [41]. It would not make the BigQuery write exactly-once, so dedup would still be needed.
- **Exactly-once BigQuery writes** with committed streams and offsets [39]. This adds a lot of complexity, and dedup on read gives the same result for our counts.
- **Dataflow.** It would add a second set of always-running workers for a small, stateless stream, and our windowing already runs in SQL (Section 3.5).

---

## 11. Contributions

*Authors: both*

**Table 14. Contribution matrix (L = lead, S = support).**

| Area | Chandana | Dinesh |
|---|---|---|
| Producer (SSE reader, resume, canary filter, publisher) | L | [confirm] |
| Processor (transform, batching, ack after write, per-row nack, insertId) | L | [confirm] |
| Dead-letter topic and retry policy | L | [confirm] |
| Spike detection (`gold_spikes`) | L | [confirm] |
| Bronze and silver DDL, migrations | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| Gold SQL views (`02_gold_views.sql`) | [confirm] | L |
| Dashboard (Streamlit, demo mode) | [confirm] | L |
| Deployment scripts (`setup.sh`, `deploy.sh`, `teardown.sh`) and IAM | [confirm] | L |
| Dockerfiles and `docker-compose.yml` | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| PySpark history job and `03_history.sql` | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| Unit tests and GitHub Actions CI | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| Architecture diagram (`docs/architecture/architecture.png`) | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| Evaluation measurements (Section 8) | [Chandana/Dinesh — confirm] | [Chandana/Dinesh — confirm] |
| Report sections | As marked under each heading | As marked under each heading |

Both team members can explain every component. Commit history on GitHub: **[MEASURE: git shortlog -sn summary per author, with a note if commits were made from a shared Cloud Shell]**.

**Use of AI tools.** [Chandana/Dinesh — confirm: statement on how AI tools were used, following the course rules.]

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

[11] J. Kreps, N. Narkhede, and J. Rao, "Kafka: A distributed messaging system for log processing," in *Proc. Int. Workshop Networking Meets Databases (NetDB)*, Athens, Greece, Jun. 2011. [Online]. Available: https://www.microsoft.com/en-us/research/wp-content/uploads/2017/09/Kafka.pdf

[12] Google Cloud, "BigQuery pricing." [Online]. Available: https://cloud.google.com/bigquery/pricing (accessed Dec. 8, 2026).

[13] M. Zaharia *et al.*, "Apache Spark: A unified engine for big data processing," *Commun. ACM*, vol. 59, no. 11, pp. 56–65, Nov. 2016, doi: 10.1145/2934664.

[14] M. Armbrust, A. Ghodsi, R. Xin, and M. Zaharia, "Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics," in *Proc. Conf. Innovative Data Systems Research (CIDR)*, Jan. 2021. [Online]. Available: https://www.cidrdb.org/cidr2021/papers/cidr2021_paper17.pdf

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

[32] D. Merkel, "Docker: Lightweight Linux containers for consistent development and deployment," *Linux Journal*, vol. 2014, Art. no. 2, Mar. 2014.

[33] Google Cloud, "Billing settings for services," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/configuring/billing-settings (accessed Dec. 8, 2026).

[34] M. Kleppmann, *Designing Data-Intensive Applications: The Big Ideas Behind Reliable, Scalable, and Maintainable Systems*. Sebastopol, CA, USA: O'Reilly Media, 2017, ch. 11.

[35] Google Cloud, "Subscription overview," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/subscription-overview (accessed Dec. 8, 2026).

[36] Google Cloud, "Handling message failures," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/handling-failures (accessed Dec. 8, 2026).

[37] Google Cloud, "Monitor Pub/Sub," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/monitoring (accessed Dec. 8, 2026).

[38] Google Cloud, "Dataproc Serverless pricing." [Online]. Available: https://cloud.google.com/dataproc-serverless/pricing (accessed Dec. 8, 2026).

[39] Google Cloud, "Introduction to the Storage Write API (gRPC)," *BigQuery Documentation*. [Online]. Available: https://docs.cloud.google.com/bigquery/docs/write-api-grpc (accessed Dec. 8, 2026).

[40] Google Cloud, "Deploy worker pools," *Cloud Run Documentation*. [Online]. Available: https://docs.cloud.google.com/run/docs/deploy-worker-pools (accessed Dec. 8, 2026).

[41] Google Cloud, "Exactly-once delivery," *Pub/Sub Documentation*. [Online]. Available: https://docs.cloud.google.com/pubsub/docs/exactly-once-delivery (accessed Dec. 8, 2026).
