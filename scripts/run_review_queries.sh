#!/usr/bin/env bash
# Three follow-up measurements for the report (fixed past windows, so the results never change):
#   M1  where the duplicates of 8/9 Dec 2026 came from (replay test, redelivery, re-publish)
#   M2  per-second drain curve of the backlog test on 9 Dec 2026
#   M3  late share in normal operation (backlog test excluded) and a clock-skew check
# Results are printed and saved in evaluation/results/. Each query costs at most a few cents.
#
#   bash scripts/run_review_queries.sh
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
OUT=evaluation/results
mkdir -p "$OUT"
q() { bq query --quiet --use_legacy_sql=false "$@"; }

echo "== M1: where did the duplicates come from?"
q --format=pretty '
WITH copies AS (
  SELECT event_id, publish_ts, ingest_ts,
         FIRST_VALUE(publish_ts) OVER w AS first_pub,
         ROW_NUMBER() OVER w AS n
  FROM wiki.silver_edits
  WHERE ts >= TIMESTAMP "2026-12-08 10:00:00 UTC" AND ts < TIMESTAMP "2026-12-09 11:00:00 UTC"
  WINDOW w AS (PARTITION BY event_id ORDER BY ingest_ts))
SELECT CASE
    WHEN ingest_ts BETWEEN TIMESTAMP "2026-12-09 10:41:00 UTC" AND TIMESTAMP "2026-12-09 10:43:00 UTC" THEN "replay test"
    WHEN publish_ts IS NULL OR first_pub IS NULL THEN "unknown (rows before publish_ts existed)"
    WHEN publish_ts = first_pub THEN "Pub/Sub redelivery"
    ELSE "published twice (reconnect or redeploy)" END AS cause,
  COUNT(*) AS extra_copies
FROM copies WHERE n > 1
GROUP BY cause ORDER BY extra_copies DESC' | tee "$OUT/m1_duplicates.txt"

echo
echo "== M2: backlog drain, rows received per second (summary; full curve in $OUT/m2_drain_per_second.csv)"
q --format=csv --max_rows=1000 '
SELECT TIMESTAMP_TRUNC(ingest_ts, SECOND) AS sec, COUNT(*) AS rows_received
FROM wiki.silver_edits
WHERE ts >= TIMESTAMP "2026-12-09 10:50:00 UTC"
  AND ingest_ts BETWEEN TIMESTAMP "2026-12-09 11:07:30 UTC" AND TIMESTAMP "2026-12-09 11:14:00 UTC"
GROUP BY sec ORDER BY sec' > "$OUT/m2_drain_per_second.csv"
# Summary in awk only (a "sort | head" pipe can end with SIGPIPE, which set -e treats as an error).
awk -F, 'NR>1 { n++; t[n]=$1; r[n]=$2; total+=$2; if ($2>peak) {peak=$2; pt=$1} }
  END {
    for (i=n; i>=1; i--) if (r[i]>60) { last=i; break }
    printf "   seconds with rows: %d, total rows: %d\n", n, total
    printf "   first second: %s (%d rows)\n", t[1], r[1]
    printf "   peak second:  %s (%d rows)\n", pt, peak
    printf "   last second with > 60 rows (end of catch-up): %s\n", t[last]
    s=0; for (i=1; i<=last; i++) s+=r[i]
    printf "   rows from first second to end of catch-up: %d in %d listed seconds\n", s, last
    print "   rows per 10-second block (first 3 minutes):"
    for (i=1; i<=n && i<=180; i++) { b+=r[i]; if (i%10==0) { printf "     %s  %d\n", t[i-9], b; b=0 } }
  }' "$OUT/m2_drain_per_second.csv" | tee "$OUT/m2_summary.txt"

echo
echo "== M3: late share in normal operation and clock skew"
q --format=pretty '
SELECT COUNT(*) AS edits,
  ROUND(100 * COUNTIF(TIMESTAMP_DIFF(ingest_ts, ts, SECOND) > 120) / COUNT(*), 3) AS late_pct,
  MIN(TIMESTAMP_DIFF(publish_ts, ts, MILLISECOND)) / 1000 AS min_source_to_publish_s,
  COUNTIF(publish_ts < ts) AS negative_source_to_publish
FROM wiki.silver_edits_dedup
WHERE ts >= TIMESTAMP "2026-12-09 08:38:00 UTC"
  AND NOT (ts BETWEEN TIMESTAMP "2026-12-09 10:55:00 UTC" AND TIMESTAMP "2026-12-09 11:12:00 UTC")' | tee "$OUT/m3_late_share.txt"

echo
echo "Done. Results saved in $OUT/. Screenshot this whole output."
