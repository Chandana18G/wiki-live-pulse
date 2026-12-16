# Wikipedia Live Pulse: Appendices A–D

These appendices belong to the team report in [`report.md`](report.md). They are kept in this separate file so that the report itself stays within the page limit. Numbers in square brackets refer to the reference list of the report.

*Author: Chandana*

## Appendix A. Data dictionary

*Author: Chandana*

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

*Author: Chandana*

**Table B1. Failure modes and how the system reacts.**

| Failure | What happens | Data lost? |
|---|---|---|
| SSE connection drops (about every 15 min) | Producer reconnects with Last-Event-ID, backoff 1–60 s | No (possible duplicates, removed by dedup) |
| Producer container restarts | The in-memory last id is lost; the producer reconnects at the live position | Edits during the restart gap can be missed (Section 10) |
| Processor crashes | Unacked messages are redelivered | No |
| BigQuery outage | Whole batch nacked; retried with backoff; after 15 attempts moved to the DLQ | No (DLQ can be replayed) |
| One invalid row | Only that message is nacked; after 15 attempts it goes to the DLQ | No |
| Malformed JSON message | Acked and dropped, counted as skipped | Yes, by design (it can never be parsed) |
| Publish fails after the Pub/Sub client's retries | Counted as failed and logged; the producer does not re-read it | Yes (rare; I saw none) |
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

**Duplicate classification (Section 7.3).** I classified every extra copy for event times from 8 December, 10:00 to 9 December, 11:00 UTC (query of 10 December 2026, `scripts/run_review_queries.sh`). A copy written during the replay test (10:41–10:43 UTC) counts as replay. Otherwise, a copy with the same Pub/Sub publish time as the first copy is a Pub/Sub redelivery, and a copy with a new publish time was published twice by the producer. Result: 13,345 replay copies, 21 Pub/Sub redeliveries, no events published twice. The raw output is in `evaluation/results/review_queries_2026-12-10.md`.

**Replay test (Section 7.5).** `scripts/ops/replay_demo.sh` tests this: after a seek over a fixed window, raw silver grows and deduplicated silver stays the same. I ran it on 9 December 2026. The subscription was rewound 10 minutes, to 10:31:19 UTC. The script counted the rows published between 10:31:19 and 10:39:19 UTC; it leaves out the last 2 minutes so that rows still arriving do not distort the count. Before the seek, this window held 10,945 raw silver rows, 10,945 distinct event IDs and 10,945 deduplicated rows. After the seek, raw silver held 21,890 rows (+10,945): every message was delivered and written a second time. Distinct event IDs and deduplicated rows stayed at 10,945 (+0). All re-delivered rows had been written by the first check, 39 s after the seek, so the processor caught up in under 40 s. Over the whole rewound 10 minutes the replay wrote 13,345 copies (Section 7.3), so the processor handled at least about 340 messages/s on a warm instance. The test therefore passed: a replay changes no deduplicated count. Topic retention is the replay source. As a precaution, the script also switched on `retain-acked-messages` (7 days) on the subscription; `infra/setup.sh` now sets it too, and it adds an estimated USD 3.5 per month, shown separately in Table D1.

**Data-quality checks (Section 8.3).** The nine checks in `sql/05_data_quality.sql` (no empty ids; raw duplicates under 1%; no duplicates after dedup; no event times in the future; no absurd gap between event time and ingest time; consistent byte counts; no canaries; newest row under 10 minutes old; silver not larger than bronze in the last hour) gave this result on 9 December 2026: **all nine checks passed, with 0 failing rows**. The checks covered about 1,795,000 silver rows (24 hours up to 10:39 UTC); the bronze-vs-silver check covered the 81,574 rows of the last hour. I ran the checks again at 10:48 UTC, after the replay test, and all nine still passed. The raw-duplicate check then counted 13,345 duplicates among 1,809,827 rows, below its 1% limit.

**Headroom (backlog-drain test).** `scripts/ops/backlog_test.sh` pauses the processor for 10 minutes so a backlog builds up, then resumes it and records Pub/Sub's backlog metrics every 30 s [37]. I ran it on 9 December 2026. The processor was paused from 10:57:23 to 11:08:01 UTC (10.6 min), and the backlog peaked at 14,878 messages. Pub/Sub's metrics showed it drained (oldest unacked message ≤ 60 s) at 11:11:00 UTC, 179 s after the restart. These metrics are sampled only every 60 s and appear with up to 2 minutes delay, so I also counted the rows the processor received in each second (`ingest_ts`). This gives the real curve (Table 3). The new instance received its first messages at 11:07:51 UTC, a few seconds before the script's restart command returned. By 11:08:36 UTC it had received 17,245 rows, the backlog plus the live stream, and from then on it settled at the live rate of about 25 rows/s. **The catch-up therefore took about 45 s, not 179 s**, at about 375 rows/s on average and up to 1,392 rows in a single second. Flow control allows at most 1,000 messages in progress, so at least about 350 rows/s were also written to BigQuery. One processor instance thus handled about **18×** the mean live rate (20.8/s) and about **9×** the busiest minute (42/s) in this configuration. The Cloud Run metrics chart for 8–9 December 2026 shows the processor's CPU utilisation (1 vCPU). It was about 5% under normal load and peaked at only about 20% while the processor cleared the backlog. Memory stayed between 20% and 25% of 512 MiB. So CPU was not the limit during catch-up. The catch-up rate was most likely limited by the round trips to BigQuery and by flow control (at most 1,000 unacknowledged messages).

## Appendix D. Cost model

*Author: Chandana*

The cost model is an **estimate** at Google Cloud list prices for Frankfurt (`europe-west3`). The prices were read from the official pricing pages on 8 December 2026 [17], [16], [12], [38]. All values are in USD. They are not billed amounts.

**Assumptions.** 730 hours per month (2,628,000 s). 15 events/s, so about 39.4 million events per month. 1.5 KiB of raw JSON per event (my sample averages about 1.4 KB), so bronze grows by about 56 GiB per month. Silver rows are billed at the 1 KB minimum per streamed row. The producer and processor each run one always-on instance with 1 vCPU and 0.5 GiB. The dashboard is active about 20 hours per month. The history job runs once a day for 10 minutes at the 12-DCU minimum. The mean rate I later measured was 20.8 events/s (Section 8.3). The data-dependent items scale linearly, so at that rate they would cost about USD 6 more per month. The fixed compute cost does not change.

Table D1 shows the model; Table D2 shows the effect of my main cost decisions.

**Table D1. Estimated monthly cost (USD, list price, estimates; 1x = the planned 15 ev/s).**

| Component | Formula | 1x (15 ev/s) | 10x (150 ev/s) | 100x (1,500 ev/s) |
|---|---|---|---|---|
| Cloud Run producer + processor (always on) | n × 2,628,000 s × (1 × 0.0000216 + 0.5 × 0.0000024) = n × 59.92, minus about 5.22 free tier | **114.6** (n = 2) | about 175 (n = 3: one producer and two processors, the second for redundancy; one processor caught up at about 375 ev/s in my test, Section 8.3, so n = 2 at about 115 may be enough) | about 355 (n ≈ 6, assumed) |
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
| Partitioned, clustered silver and time-filtered views | Full scans | Only recent partitions | About 22 MiB per query on average (4.27 GiB billed for 197 query jobs over 7 days, up to 9 Dec 2026); I did not build an unpartitioned copy to compare against |
| `teardown.sh` when idle | About 4.4/day | About 0.1/day (storage only) | Data kept |
