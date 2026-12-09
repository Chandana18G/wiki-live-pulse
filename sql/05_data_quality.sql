-- Wikipedia Live Pulse: data quality checks.
-- One result table, one row per check:
--   check_name STRING, failed_rows INT64, total_rows INT64, passed BOOL
-- Run:  bash scripts/run_quality_checks.sh   (exits non-zero if any check fails)
--   or: bq query --use_legacy_sql=false < sql/05_data_quality.sql
--
-- Every query on silver filters on ts (the partition column), so BigQuery only scans
-- the last one or two daily partitions. The window is the last 24 hours unless noted.
-- Thresholds:
--   duplicate rate in raw silver   <= 1 %  (Pub/Sub is at-least-once, a few repeats are normal)
--   duplicates in the dedup view   = 0
--   ts in the future               ts > ingest_ts + 5 min   (clock skew)
--   absurd ts / ingest_ts gap      ts > ingest_ts + 1 hour  (parsing or unit errors, e.g. ms vs s)
--   freshness                      newest ingest_ts at most 10 minutes old

-- 1. event_id is NULL or empty (the column is NOT NULL, but '' would still get in).
SELECT
  'null_or_empty_event_id'                         AS check_name,
  COUNTIF(event_id IS NULL OR TRIM(event_id) = '') AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNTIF(event_id IS NULL OR TRIM(event_id) = '') = 0 AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 2. Duplicate event_id in raw silver: failed_rows = extra copies. Passes up to 1 %.
SELECT
  'duplicate_event_id_raw_silver'                  AS check_name,
  COUNT(*) - COUNT(DISTINCT event_id)              AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNT(*) - COUNT(DISTINCT event_id) <= 0.01 * COUNT(*) AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 3. Duplicate event_id in the dedup view: must be exactly 0.
SELECT
  'duplicate_event_id_dedup_view'                  AS check_name,
  COUNT(*) - COUNT(DISTINCT event_id)              AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNT(*) - COUNT(DISTINCT event_id) = 0          AS passed
FROM wiki.silver_edits_dedup
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 4. Event time in the future: ts more than 5 minutes after the processor wrote the row.
SELECT
  'ts_in_future'                                   AS check_name,
  COUNTIF(ts > TIMESTAMP_ADD(ingest_ts, INTERVAL 5 MINUTE)) AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNTIF(ts > TIMESTAMP_ADD(ingest_ts, INTERVAL 5 MINUTE)) = 0 AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 5. ingest_ts earlier than ts by an absurd amount (> 1 hour): not clock skew any more,
--    but a broken timestamp (wrong unit, wrong time zone, garbage in the source).
SELECT
  'ingest_ts_before_ts_absurd'                     AS check_name,
  COUNTIF(ingest_ts < TIMESTAMP_SUB(ts, INTERVAL 1 HOUR)) AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNTIF(ingest_ts < TIMESTAMP_SUB(ts, INTERVAL 1 HOUR)) = 0 AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 6. bytes_changed must equal length_new - length_old whenever both lengths are present.
--    total_rows = rows where both lengths are present.
SELECT
  'bytes_changed_mismatch'                         AS check_name,
  COUNTIF(bytes_changed IS NULL OR bytes_changed != length_new - length_old) AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNTIF(bytes_changed IS NULL OR bytes_changed != length_new - length_old) = 0 AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
  AND length_old IS NOT NULL
  AND length_new IS NOT NULL

UNION ALL

-- 7. Wikimedia test ("canary") events must not reach the dedup view.
SELECT
  'canary_rows_in_dedup_view'                      AS check_name,
  COUNTIF(domain = 'canary')                       AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COUNTIF(domain = 'canary') = 0                   AS passed
FROM wiki.silver_edits_dedup
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 8. Freshness: minutes since the newest ingest_ts. failed_rows holds the minutes
--    (-1 = no rows at all in the last 24 h), total_rows = rows seen. Fails above 10 min.
SELECT
  'freshness_minutes_since_last_ingest'            AS check_name,
  COALESCE(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingest_ts), MINUTE), -1) AS failed_rows,
  COUNT(*)                                         AS total_rows,
  COALESCE(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingest_ts), MINUTE) <= 10, FALSE) AS passed
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)

UNION ALL

-- 9. Bronze vs silver reconciliation over the last hour of ingest_ts. Bronze stores every
--    event, silver only edits (no canaries, no log/new-page events), and the processor
--    writes bronze before silver, so silver <= bronze. failed_rows = silver rows in excess
--    of bronze, total_rows = bronze rows. Silver is filtered on ts (24 h) for partition
--    pruning; bronze is partitioned on ingest_ts, so its ingest_ts filter prunes it.
SELECT
  'bronze_vs_silver_last_hour'                     AS check_name,
  GREATEST(s.silver_rows - b.bronze_rows, 0)       AS failed_rows,
  b.bronze_rows                                    AS total_rows,
  s.silver_rows <= b.bronze_rows                   AS passed
FROM
  (SELECT COUNT(*) AS bronze_rows
   FROM wiki.bronze_events
   WHERE ingest_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) AS b
CROSS JOIN
  (SELECT COUNT(*) AS silver_rows
   FROM wiki.silver_edits
   WHERE ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 24 HOUR)
     AND ingest_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)) AS s

ORDER BY check_name;
