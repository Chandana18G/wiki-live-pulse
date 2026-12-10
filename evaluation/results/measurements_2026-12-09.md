# Main measurements, 9 December 2026

Record of the measurements behind Section 8 of the report (`docs/report/report.md`), with the
query or script that produced each one. The values were read from the query output in Cloud Shell
and the Google Cloud console on 9 December 2026 and copied by hand; the raw CSV files of that run
were not saved.

Most queries in `sql/06_evaluation.sql` and `sql/05_data_quality.sql` look back from the current
time (for example "the last 24 hours"), so re-running them today gives new numbers for a new
window, not these. The follow-up queries of 10 December read fixed past windows and are in
[`review_queries_2026-12-10.md`](review_queries_2026-12-10.md).

The final version of the pipeline was deployed on 9 December 2026 at 08:38 UTC. All times are UTC.

## Latency (report Table 2)

Source: `latency_percentiles` in `sql/06_evaluation.sql`, over 162,488 events with `publish_ts`
from 08:38 to 10:39 on 9 December 2026 (first delivery of each event, `silver_edits_dedup`).

| Stage | p50 (s) | p95 (s) | p99 (s) | max (s) |
|---|---|---|---|---|
| End to end: `ingest_ts - ts` | 0.49 | 0.94 | 1.14 | 17.88 |
| Source to Pub/Sub: `publish_ts - ts` | 0.47 | 0.92 | 1.10 | 2.68 |
| Pub/Sub to processor: `ingest_ts - publish_ts` | 0.01 | 0.03 | 0.04 | 17.05 |

Dashboard freshness (`CURRENT_TIMESTAMP() - MAX(ingest_ts)`), 12:40: 2 s.

## Throughput, duplicates and data quality (report Table 3)

| Measure | Value | Source |
|---|---|---|
| Edits in the 24 h up to 10:48 | 1,796,549 (20.8 per second) | `throughput` |
| Busiest minute | 2,521 edits (42.0 per second), 8 Dec 23:07 | `throughput` |
| Raw silver rows / distinct event ids, same 24 h | 1,810,001 / 1,796,656: 13,345 duplicates (0.74%) | `duplicate_rate` |
| Duplicates after dedup | 0 | check 3 of `05_data_quality.sql` |
| Dead-lettered messages, 10:39 | 0 | `scripts/ops/dlq_inspect.sh` |
| Canary rows in bronze before the producer filter (until 08:38) | 0 of 2,453,844 | ad-hoc query on `bronze_events` |
| Bot-flagged share, 24 h, queried 12:40 | 44.9% of 1,797,810 edits | ad-hoc query on `silver_edits_dedup` |
| Top wikis in that window | Commons 619,338 (79.6% bot), Wikidata 584,141 (7.0% bot), English Wikipedia 183,790 (32.3% bot) | same query |
| Late share (more than 2 min), 24 h up to 12:40 | 0.79%, almost all from the backlog test | ad-hoc query on `silver_edits_dedup` |

The duplicates were later traced to the replay test, and the late share outside the backlog test
was 0.000% of 1,866,480 edits (`review_queries_2026-12-10.md`, M1 and M3).

## Data-quality checks (`scripts/run_quality_checks.sh`, `sql/05_data_quality.sql`)

Run at about 10:39 over about 1,795,000 silver rows (24 h), and again at 10:48 after the replay
test. All nine checks passed with 0 failing rows both times. At 10:48 the raw-duplicate check
counted 13,345 duplicates among 1,809,827 rows, below its 1% limit.

| # | Check | Result |
|---|---|---|
| 1 | `null_or_empty_event_id` | passed |
| 2 | `duplicate_event_id_raw_silver` (up to 1% allowed) | passed |
| 3 | `duplicate_event_id_dedup_view` | passed |
| 4 | `ts_in_future` | passed |
| 5 | `ts_absurdly_old` | passed |
| 6 | `bytes_changed_mismatch` | passed |
| 7 | `canary_rows_in_dedup_view` | passed |
| 8 | `freshness_minutes_since_last_ingest` | passed |
| 9 | `bronze_vs_silver_last_hour` (81,574 rows) | passed |

## Spikes (report Section 5.4)

Source: `spikes` in `sql/06_evaluation.sql`, 24 h up to 10:48: 29 of 1,440 minutes flagged
(z > 3), highest z-score 16.9.

## Replay test (`scripts/ops/replay_demo.sh`, report Section 7.5)

Subscription rewound by 10 minutes to 10:31:19. Window checked: rows published 10:31:19 to 10:39:19.

| | Before seek | After seek |
|---|---|---|
| Raw silver rows | 10,945 | 21,890 |
| Distinct event ids | 10,945 | 10,945 |
| Deduplicated rows | 10,945 | 10,945 |

All re-delivered rows were written by the first check, 39 s after the seek. Over the full rewound
10 minutes the replay wrote 13,345 copies.

## Backlog-drain test (`scripts/ops/backlog_test.sh`, report Section 8.3)

| Measure | Value |
|---|---|
| Processor paused | 10:57:23 to 11:08:01 (10.6 min) |
| Peak backlog | 14,878 messages |
| Drained according to Pub/Sub metrics | 11:11:00, 179 s after the restart (metrics sampled every 60 s) |
| Drained according to `ingest_ts` per second | about 45 s: first message 11:07:51, 17,245 rows by 11:08:36 |
| Catch-up rate | about 375 rows/s on average, 1,392 in the busiest second |
| Processor CPU / memory during catch-up | about 20% of 1 vCPU / 20–25% of 512 MiB (Cloud Run metrics) |

## Query cost (report Table D2)

Source: `bytes_billed_7d` in `sql/06_evaluation.sql`: 4.27 GiB billed for 197 query jobs over the
7 days up to 9 December, about 22 MiB per query on average.

## Billing

Billing overview, 1–9 December 2026: gross cost USD 6.49, covered in full by education credits
(net USD 0.00).
