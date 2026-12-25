# Wikipedia Live Pulse

[![tests](https://github.com/Chandana18G/wiki-live-pulse/actions/workflows/tests.yml/badge.svg)](https://github.com/Chandana18G/wiki-live-pulse/actions/workflows/tests.yml)

Real-time analytics of Wikipedia edits on Google Cloud Platform.
Course project for *Cloud Computing and Data Architectures*, 2026.

**Team:** Chandana Gurusiddappa (design, code, deployment, evaluation, report) and Dinesh Swaminathan (security, advantages and disadvantages of the design)

**Status:** the Google Cloud deployment ran from 7 to 19 December 2026 and is now offline, because the
education credits ended. You can still run the pipeline with real live edits on your own computer:
[Run locally](#run-locally).

![Dashboard on Google Cloud, 8 December 2026](docs/images/dashboard-2026-12-08.png)

*The dashboard on Google Cloud, 8 December 2026.*

**Docs:** [team report](docs/report/report.md) · [report appendices](docs/report/appendices.md) · [architecture (C4)](docs/architecture/README.md) · [design decisions (ADRs)](docs/adr/README.md) · [ops scripts](scripts/ops/README.md)

## Question

How is Wikipedia being edited right now: how much by bots vs humans, which pages are trending,
and when do unusual spikes in edit activity happen?

## Results (measured on the deployed system, 9 Dec 2026)

| Measure | Result |
|---|---|
| Throughput | 1,796,549 edits in 24 h, mean **20.8 edits/s**, peak 42 edits/s (2,521 in one minute) |
| Latency, Wikimedia event time → processor | p50 **0.49 s**, p95 **0.94 s**, p99 **1.14 s** (162,488 events) |
| Freshness | newest row 2 s old |
| Data quality | **9/9 checks passed**; 0 dead-lettered messages |
| Duplicates | 0.74% in raw silver, all from the replay test; **21 in 25 h** in normal operation; **0** after dedup |
| Late events (> 2 min) | **0.000%** of 1,866,480 edits in normal operation; no clock skew seen |
| Replay (Pub/Sub seek, 10 min) | 13,345 events written a second time, deduplicated counts unchanged → **PASS** |
| Backlog test | 10.6 min pause → 14,878 messages queued; one instance caught up in **about 45 s** (about 375 rows/s, peak 1,392/s) → about **18× the mean rate** at ~20% CPU |
| Bot-flagged share | 44.9% of all edits (Commons 79.6%, Wikidata 7.0%, English Wikipedia 32.3%) |
| Spikes (z > 3) | 29 of 1,440 minutes; bursts are far more common than a normal distribution predicts |
| Billed cost | USD 6.49 for 1–9 Dec, fully covered by education credits |

Details and method: [report, section 8](docs/report/report.md#8-evaluation). Recorded results: [`evaluation/results/`](evaluation/results/); re-run with `scripts/run_evaluation.sh`.

## Architecture (Kappa + Medallion)

![Architecture](docs/architecture/architecture.png)

```
Wikipedia EventStreams (SSE)
   -> producer   (Docker, Cloud Run)      reads the stream, publishes edit events
   -> Pub/Sub    topic: wiki-edits        event log, 7-day retention, replay with seek
   -> processor  (Docker, Cloud Run)      bronze + silver rows, ack after write, per-row nack
                                          after 15 failed deliveries -> dead-letter topic wiki-edits-dlq
   -> BigQuery   bronze -> silver -> gold views (incl. spike detection)
   -> dashboard  (Streamlit, Cloud Run)   edits/min, bot vs human share, top-10 pages
```

| Layer | Table / view | Content |
|---|---|---|
| Bronze | `wiki.bronze_events` | Raw JSON of every event, kept 30 days |
| Silver | `wiki.silver_edits` | One typed row per edit, partitioned by day, clustered by wiki and bot flag. No user names. |
| Silver | `wiki.silver_edits_dedup` | Silver without duplicates (Pub/Sub is at-least-once) |
| Gold | `wiki.gold_edits_per_minute` | Chart 1: edits per minute, bots vs humans |
| Gold | `wiki.gold_bot_share_hourly` | Chart 2: bot share per hour |
| Gold | `wiki.gold_top_pages_1h` | Chart 3: top 10 articles in the last hour |
| Gold | `wiki.gold_spikes` | z-score per minute vs previous 60 minutes, spike if z > 3 |
| Gold (batch) | `wiki.gold_hourly_history` | Edits per hour over the last days (PySpark job on Dataproc Serverless, default 30 days) |
| Gold (batch) | `wiki.gold_wiki_daily` | Edits per wiki and day (same job) |

## Repository layout

| Folder | Content |
|---|---|
| `producer/` | Reads the stream, publishes to Pub/Sub |
| `processor/` | Pub/Sub → BigQuery bronze + silver |
| `sql/` | Table DDL, gold views, `03_history.sql` (SQL alternative to the history job), `04_migrations.sql`, `05_data_quality.sql`, `06_evaluation.sql` |
| `dashboard/` | Streamlit dashboard (Cloud Run); `DEMO_MODE=1` runs it without GCP |
| `batch/` | PySpark history job for Dataproc Serverless + `run_history.sh` |
| `infra/` | `setup.sh`, `deploy.sh`, `teardown.sh` |
| `docs/` | Project report, architecture diagram + C4 diagrams, architecture decision records |
| `tests/` | 38 unit tests (transform, processor, producer, dashboard, PySpark history job, SQL files) |
| `.github/workflows/` | CI: runs `pytest` (with Java + PySpark) on every push and pull request to `main` |
| `scripts/` | Data-quality and evaluation runners, access test, peek subscriber |
| `scripts/ops/` | Replay demo, backlog-drain test, monitoring alerts, dead-letter inspection |
| `evaluation/results/` | Recorded measurements of 9 and 10 Dec 2026; `run_evaluation.sh` also writes CSV files here |
| `data/sample/` | 50 real sample events |

## Deploy to GCP (from Google Cloud Shell, no local installs)

1. Open [Cloud Shell](https://shell.cloud.google.com) and clone this repo.
2. Select your project and run the one-time setup:
   ```bash
   gcloud config set project <YOUR_PROJECT_ID>
   bash infra/setup.sh
   ```
   This enables the APIs (incl. Dataproc), creates the Pub/Sub topic and subscription, the
   BigQuery dataset, tables and views, the image repository, one service account per
   component (`wiki-producer`, `wiki-processor`, `wiki-dashboard`), and the temp bucket for
   the history job. It is safe to run again.
3. Build and deploy producer, processor and dashboard (Cloud Build builds the images, no local Docker needed):
   ```bash
   bash infra/deploy.sh                 # or only some: bash infra/deploy.sh dashboard
   ```
4. Check that data arrives (wait a minute):
   ```bash
   bq query --use_legacy_sql=false 'SELECT COUNT(*) FROM wiki.silver_edits'
   bq query --use_legacy_sql=false 'SELECT * FROM wiki.gold_top_pages_1h'
   ```
5. Open the dashboard. `deploy.sh` prints the URL at the end; to get it again:
   ```bash
   gcloud run services describe wiki-dashboard --region europe-west3 --format='value(status.url)'
   ```
6. Once silver has some data, run the PySpark history job on Dataproc Serverless
   (writes `wiki.gold_hourly_history` and `wiki.gold_wiki_daily`):
   ```bash
   bash batch/run_history.sh
   ```
   SQL-only alternative: `bq query --use_legacy_sql=false < sql/03_history.sql`.
7. After an hour or more of data, check and measure the pipeline:
   ```bash
   bash scripts/ops/setup_monitoring.sh     # alert policies + monitoring dashboard (run first)
   bash scripts/run_quality_checks.sh       # 9 data-quality checks, exits 1 if one fails
   bash scripts/run_evaluation.sh           # latency p50/p95/p99, throughput, duplicates -> evaluation/results/
   bash scripts/ops/replay_demo.sh          # Pub/Sub seek: raw rows grow, deduplicated count stays the same
   bash scripts/ops/backlog_test.sh         # pause processor 10 min, measure drain rate
   bash scripts/ops/dlq_inspect.sh          # count and preview dead-lettered messages
   bash scripts/run_review_queries.sh       # duplicate causes, per-second drain curve, late share
   ```
   **Careful:** `backlog_test.sh` pauses the *live* processor (run it inside `tmux`, so a
   Cloud Shell disconnect does not interrupt it), and `replay_demo.sh` writes real duplicates.
   A replay of 20 minutes or more pushes raw duplicates over the 1% data-quality limit for 24 hours.
   See [scripts/ops/README.md](scripts/ops/README.md) for expected output.
8. When you don't need it running, remove the Cloud Run services (data is kept):
   `bash infra/teardown.sh`.

## Cost

Estimated at Frankfurt list prices: about **USD 134 per month** (about USD 4.40 per day) at
~15 edits/s. About 85% of that is the producer and processor, which run always-on
(`--min-instances 1`, CPU always allocated). See section 8.4 of the report for the full model,
including 10x and 100x load. The dashboard scales to zero and costs next to nothing when nobody opens it.
BigQuery storage and queries stay small thanks to partitioning and time-filtered views;
each history-job run is billed only for its runtime. Run `bash infra/teardown.sh` whenever you
don't need live data, and set a budget alert (Billing > Budgets & alerts).

Actually billed so far: **USD 6.49 for 1–9 December 2026**, all of it covered by education credits.

## Run locally

```bash
python tests/test_transform.py && python tests/test_processor.py     # unit tests, no GCP
pip install pytest pandas requests && pytest -q tests                 # all tests (PySpark tests need Java)

cd producer && pip install -r requirements.txt
DRY_RUN=1 MAX_EVENTS=20 python producer.py                            # print live edits

cd ../processor && pip install -r requirements.txt
DRY_RUN=1 SOURCE_FILE=../data/sample/sample_events.jsonl python processor.py   # transform sample

cd ../dashboard && pip install -r requirements.txt
DEMO_MODE=1 streamlit run app.py                                      # dashboard with demo data
```
PowerShell: set variables before the command, e.g. `$env:DRY_RUN=1; $env:MAX_EVENTS=20; python producer.py`
or for the dashboard `cd dashboard; pip install -r requirements.txt; $env:DEMO_MODE=1; streamlit run app.py`.

### Live demo with Docker (real Wikipedia edits, no Google Cloud)

```bash
docker compose -f docker-compose.live.yml up --build     # dashboard: http://localhost:8501
docker compose -f docker-compose.live.yml down -v        # stop and delete the local data
```

The first numbers appear after one to two minutes. The producer and processor are the same code as in
the cloud. Two parts are local: the Pub/Sub emulator replaces Pub/Sub, and a SQLite file replaces
BigQuery. The dashboard repeats the logic of the gold views on that file.

### Docker without storing data

With Docker Desktop: `docker compose up --build` runs all three of our components as containers
against a local Pub/Sub emulator, with no Google Cloud access:
- **producer**: reads the live Wikipedia stream and publishes to the emulator (health: http://localhost:8080)
- **processor**: pulls from the emulator and builds the bronze and silver rows; with `DRY_RUN=1` it
  prints them instead of writing to BigQuery (health: http://localhost:8081)
- **dashboard**: demo mode with generated data at http://localhost:8501

If port 8085 is already taken on your machine, start it with another host port for the emulator,
e.g. `PUBSUB_HOST_PORT=18085 docker compose up --build` (PowerShell: `$env:PUBSUB_HOST_PORT=18085`).
`scripts/peek_subscriber.py` is a small extra subscriber for looking at raw messages.

## Configuration

| Component | Variable | Default | Meaning |
|---|---|---|---|
| all | `PROJECT_ID` | (required unless dry run / demo mode) | GCP project |
| producer, processor | `DRY_RUN` | `0` | `1` = print instead of publish/write |
| all | `PORT` | `8080` | HTTP port (Cloud Run needs one) |
| producer | `TOPIC_ID` | `wiki-edits` | Pub/Sub topic |
| producer | `MAX_EVENTS` | `0` | Stop after N events (`0` = forever) |
| producer | `CREATE_TOPIC` | `0` | `1` = create the topic if missing (emulator) |
| producer | `LOG_EVERY` | `100` | Progress line every N events |
| processor | `SUBSCRIPTION_ID` | `wiki-edits-processor` | Pub/Sub subscription |
| processor | `BQ_DATASET` | `wiki` | BigQuery dataset |
| processor | `BATCH_SIZE` / `FLUSH_SECONDS` | `500` / `2` | Write when either is reached |
| processor | `SOURCE_FILE` | (empty) | Read a .jsonl file instead of Pub/Sub |
| dashboard | `BQ_DATASET` | `wiki` | BigQuery dataset to read |
| dashboard | `DEMO_MODE` | `0` | `1` = generated demo data, no GCP |
| processor, dashboard | `LOCAL_DB` | (empty) | Path of a SQLite file to use instead of BigQuery (live demo with Docker) |

## Design decisions

Full records with alternatives and trade-offs: [docs/adr/](docs/adr/README.md).

- **Kappa, not Lambda:** the source is a stream; Pub/Sub retains 7 days and supports seek,
  and bronze keeps the raw events, so reprocessing never needs a second batch code path.
- **History job is analysis, not a Lambda batch layer:** the PySpark job on Dataproc Serverless
  reads the already-processed silver table and builds *different* tables (hourly history, per-wiki
  daily). It does not recompute the live views from raw data, so there is still only one
  processing path for the stream.
- **Ack after write:** the processor acknowledges messages only after BigQuery accepted them
  (at-least-once). Duplicates are removed by insert ids and by `silver_edits_dedup`.
- **Dead-letter topic, per-row nack:** a message BigQuery rejects is retried alone and moved to
  `wiki-edits-dlq` after 15 attempts, so one bad row cannot block or dead-letter a whole batch.
- **Stateless processor:** spike detection runs in SQL on the gold layer, so the processor
  could scale to several instances without sharing state.
- **Cost:** serverless everywhere; partitioned tables and time-filtered views keep queries small;
  bronze partitions expire after 30 days; the dashboard scales to zero; `teardown.sh` stops the
  always-on services.
- **Privacy:** user names stay in bronze only (30 days) and never reach silver or gold.

## Data source

[Wikimedia EventStreams](https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams),
stream `recentchange`. Public, no API key; a descriptive User-Agent is required.

## License

MIT, see [LICENSE](LICENSE).
