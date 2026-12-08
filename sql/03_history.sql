-- Wikipedia Live Pulse: history tables in pure SQL.
-- Same output as the PySpark job batch/history_job.py (same tables, columns, types),
-- so you can use either one. Good as a BigQuery scheduled query (e.g. daily at 01:00 UTC):
--   bq query --use_legacy_sql=false < sql/03_history.sql
--
-- Dedup: Pub/Sub is at-least-once, so keep one row per event_id (earliest ingest_ts).
-- Partition filter: ts >= start of the day 30 days ago, so BigQuery only scans
-- the last 30 daily partitions of silver_edits. Dates/hours are UTC.

CREATE OR REPLACE TABLE wiki.gold_hourly_history
OPTIONS (description = 'Edits and bot share per UTC date and hour, last 30 days') AS
WITH dedup AS (
  SELECT ts, is_bot
  FROM wiki.silver_edits
  WHERE ts >= TIMESTAMP(DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 30 DAY))
    AND COALESCE(domain, '') != 'canary'   -- Wikimedia test events
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingest_ts ASC NULLS LAST, ts) = 1
)
SELECT
  DATE(ts, 'UTC')                                         AS date,
  EXTRACT(HOUR FROM ts AT TIME ZONE 'UTC')                AS hour,
  COUNT(*)                                                AS edits,
  COUNTIF(is_bot)                                         AS bot_edits,
  CAST(ROUND(100 * COUNTIF(is_bot) / COUNT(*), 1) AS FLOAT64) AS bot_share_pct
FROM dedup
GROUP BY date, hour;

CREATE OR REPLACE TABLE wiki.gold_wiki_daily
OPTIONS (description = 'Edits and bot share per UTC date and wiki, last 30 days') AS
WITH dedup AS (
  SELECT ts, wiki, is_bot
  FROM wiki.silver_edits
  WHERE ts >= TIMESTAMP(DATE_SUB(CURRENT_DATE('UTC'), INTERVAL 30 DAY))
    AND COALESCE(domain, '') != 'canary'   -- Wikimedia test events
  QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY ingest_ts ASC NULLS LAST, ts) = 1
)
SELECT
  DATE(ts, 'UTC')                                         AS date,
  wiki,
  COUNT(*)                                                AS edits,
  CAST(ROUND(100 * COUNTIF(is_bot) / COUNT(*), 1) AS FLOAT64) AS bot_share_pct
FROM dedup
GROUP BY date, wiki;
