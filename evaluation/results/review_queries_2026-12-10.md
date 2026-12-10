# Follow-up measurements, 10 December 2026

Output of `bash scripts/run_review_queries.sh`, run in Cloud Shell on 10 December 2026 at about
09:50 UTC, copied from the terminal. All three queries read fixed past windows, so re-running them
gives the same result (until bronze/silver data expires). The script also writes the raw files
`m1_duplicates.txt`, `m2_drain_per_second.csv`, `m2_summary.txt` and `m3_late_share.txt`.

## M1. Causes of the duplicate rows (event time 8 Dec 10:00 to 9 Dec 11:00 UTC)

| cause | extra_copies |
|---|---|
| replay test | 13,345 |
| Pub/Sub redelivery | 21 |

No copies were "published twice (reconnect or redeploy)" and none were "unknown".

## M2. Backlog drain after the 10-minute pause, rows received per second

- peak second: 2026-12-09 11:08:24 (1,392 rows)
- last second with > 60 rows (end of catch-up): 2026-12-09 11:08:36
- rows from the first second to the end of catch-up: 17,245 in 33 listed seconds

Rows per 10 listed seconds:

| block starts (UTC) | rows |
|---|---|
| 11:07:51 | 5,240 |
| 11:08:04 | 5,095 |
| 11:08:20 | 5,656 |
| 11:08:33 | 1,437 |
| 11:08:44 | 254 |
| 11:08:54 | 238 |
| 11:09:04 | 265 |
| 11:09:14 | 233 |
| 11:09:24 | 245 |
| 11:09:34 | 243 |
| 11:09:44 | 254 |
| 11:09:54 | 270 |
| 11:10:04 | 249 |
| 11:10:14 | 251 |
| 11:10:24 | 261 |
| 11:10:34 | 265 |
| 11:10:44 | 249 |
| 11:10:54 | 290 |

Catch-up: 11:07:51 to 11:08:36 UTC, about 45 s, 17,245 rows, about 375 rows/s on average.
After that the rate is the live stream, about 25 rows/s.

## M3. Late share in normal operation and clock skew

Event time from 9 Dec 08:38 UTC to the query time, backlog-test window 10:55–11:12 UTC excluded.

| edits | late_pct (> 2 min) | min_source_to_publish_s | negative_source_to_publish |
|---|---|---|---|
| 1,866,480 | 0.0 | 0.075 | 0 |
