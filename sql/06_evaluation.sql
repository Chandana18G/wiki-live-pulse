-- Wikipedia Live Pulse: evaluation queries for the report.
-- Run all of them and save CSVs:  bash scripts/run_evaluation.sh
-- (it splits this file at the "-- @query: <name>" lines and writes
--  evaluation/results/<timestamp>_<name>.csv for each query).
-- A single query can also be pasted into the BigQuery console.
--
-- Every query on silver filters on ts (the partition column) so only recent
-- partitions are scanned. Window: last 24 hours unless noted.


-- @query: latency_percentiles
-- (a) End-to-end latency in seconds, split into stages:
--       source_to_publish   = publish_ts - ts         Wikimedia -> producer -> Pub/Sub
--       publish_to_processor = ingest_ts - publish_ts  Pub/Sub -> processor (before batching)
--       total               = ingest_ts  - ts         end to end
--     Only rows with publish_ts (rows written before 04_migrations.sql have NULL).
--     Uses the dedup view, i.e. the FIRST delivery of each event (redeliveries would
--     otherwise inflate the tail). APPROX_QUANTILES(x, 100)[OFFSET(n)] = n-th percentile.
--     ts = meta.dt, Wikimedia's event-intake time, with millisecond precision.
--     ingest_ts = when the processor RECEIVED the message, before batching: the batch
--     wait (<= 2 s) and the BigQuery insert are not included.
WITH d AS (
  SELECT ts, publish_ts, ingest_ts
  FROM wiki.silver_edits_dedup
  WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
    AND publish_ts IS NOT NULL
    AND ingest_ts IS NOT NULL
),
lat AS (
  SELECT stage.name AS stage, stage.seconds AS seconds
  FROM d,
  UNNEST([
    STRUCT('1_source_to_publish'   AS name, TIMESTAMP_DIFF(publish_ts, ts, MILLISECOND) / 1000 AS seconds),
    STRUCT('2_publish_to_processor' AS name, TIMESTAMP_DIFF(ingest_ts, publish_ts, MILLISECOND) / 1000 AS seconds),
    STRUCT('3_total'               AS name, TIMESTAMP_DIFF(ingest_ts, ts, MILLISECOND) / 1000 AS seconds)
  ]) AS stage
)
SELECT
  stage,
  COUNT(*)                                                 AS events,
  ROUND(APPROX_QUANTILES(seconds, 100)[OFFSET(50)], 2)     AS p50_s,
  ROUND(APPROX_QUANTILES(seconds, 100)[OFFSET(95)], 2)     AS p95_s,
  ROUND(APPROX_QUANTILES(seconds, 100)[OFFSET(99)], 2)     AS p99_s,
  ROUND(MAX(seconds), 2)                                   AS max_s
FROM lat
GROUP BY stage
ORDER BY stage;


-- @query: throughput
-- (b) Throughput, last 24 hours, deduplicated edits per minute (by event time ts).
--     avg_events_per_sec  = average over minutes that had at least one edit
--     peak_events_per_sec = busiest minute / 60, with that minute in peak_minute.
--     The current (still incomplete) minute is excluded.
WITH per_minute AS (
  SELECT TIMESTAMP_TRUNC(ts, MINUTE) AS minute, COUNT(*) AS edits
  FROM wiki.silver_edits_dedup
  WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
    AND ts < TIMESTAMP_TRUNC(CURRENT_TIMESTAMP(), MINUTE)
  GROUP BY minute
)
SELECT
  COUNT(*)                                       AS minutes_observed,
  SUM(edits)                                     AS total_events,
  ROUND(AVG(edits) / 60, 2)                      AS avg_events_per_sec,
  ROUND(AVG(edits), 1)                           AS avg_events_per_min,
  ROUND(MAX(edits) / 60, 2)                      AS peak_events_per_sec,
  MAX(edits)                                     AS peak_events_per_min,
  ARRAY_AGG(minute ORDER BY edits DESC LIMIT 1)[SAFE_OFFSET(0)] AS peak_minute
FROM per_minute;


-- @query: duplicate_rate
-- (c) Duplicate rate in raw silver, last 24 hours. Pub/Sub delivers at least once,
--     so the same event_id can be stored more than once (BigQuery insert ids only
--     catch repeats within about a minute). raw_per_distinct = 1.0 means no duplicates.
SELECT
  COUNT(*)                                                     AS raw_rows,
  COUNT(DISTINCT event_id)                                     AS distinct_event_ids,
  COUNT(*) - COUNT(DISTINCT event_id)                          AS duplicate_rows,
  ROUND(SAFE_DIVIDE(COUNT(*), COUNT(DISTINCT event_id)), 5)    AS raw_per_distinct,
  ROUND(100 * SAFE_DIVIDE(COUNT(*) - COUNT(DISTINCT event_id), COUNT(*)), 3) AS duplicate_pct
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR);


-- @query: spikes
-- (d) Spikes detected by wiki.gold_spikes in the last 24 hours (z-score > 3 against
--     the previous 60 minutes). gold_spikes reads gold_edits_per_minute, which already
--     filters silver_edits_dedup on ts (last 24 hours).
SELECT
  COUNTIF(is_spike)                                      AS spike_minutes,
  COUNT(*)                                               AS minutes_scored,
  MAX(z_score)                                           AS max_z_score,
  ARRAY_AGG(IF(is_spike, minute, NULL) IGNORE NULLS ORDER BY minute DESC LIMIT 1)[SAFE_OFFSET(0)]
                                                         AS last_spike_minute
FROM wiki.gold_spikes
WHERE minute >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR);


-- (e) How to read "bytes processed" (cost). No query here, just notes for the report.
--     BigQuery on-demand pricing charges for the bytes a query READS (bytes billed),
--     not for rows returned. Where to see it:
--       * Console: before running, the editor shows "This query will process X MB";
--         after running, Job information shows "Bytes processed" and "Bytes billed".
--       * CLI: bq query --dry_run --use_legacy_sql=false < file.sql   (estimate, free)
--              bq show --format=prettyjson -j <job_id>   -> statistics.totalBytesProcessed
--       * Afterwards for all jobs: query (f) below.
--     Bytes billed are rounded up to at least 10 MB per table referenced. The first
--     1 TiB per month is free; above that the per-TiB price depends on the region (see
--     the BigQuery pricing page for europe-west3). Partition filters on ts are what keep
--     these numbers small: without them every query would scan all of silver_edits.
--     Not included: streaming inserts from the processor (billed per GB ingested) and
--     storage, which appear separately in Billing reports.


-- @query: bytes_billed_7d
-- (f) Bytes billed by query jobs that read this dataset in the last 7 days, per day
--     plus a total row (day = NULL). Needs permission to list all jobs in the project
--     (e.g. roles/bigquery.resourceViewer or project Owner); otherwise use
--     INFORMATION_SCHEMA.JOBS_BY_USER for your own jobs only.
--     JOBS_BY_PROJECT is partitioned by creation_time, so that filter keeps it cheap.
SELECT
  DATE(creation_time)                                     AS day,
  COUNT(*)                                                AS query_jobs,
  SUM(total_bytes_processed)                              AS bytes_processed,
  SUM(total_bytes_billed)                                 AS bytes_billed,
  ROUND(SUM(total_bytes_billed) / POW(1024, 3), 3)        AS gib_billed,
  ROUND(SUM(total_bytes_billed) / POW(1024, 4), 6)        AS tib_billed
FROM `region-europe-west3`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
  AND state = 'DONE'
  AND EXISTS (SELECT 1 FROM UNNEST(referenced_tables) AS t WHERE t.dataset_id = 'wiki')
GROUP BY ROLLUP (day)
ORDER BY day IS NULL, day;
