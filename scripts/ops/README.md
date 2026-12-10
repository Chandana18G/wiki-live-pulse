# Operations scripts (evidence for the report)

Four Cloud Shell scripts that turn the pipeline's claims into measured evidence. They use the
same conventions as `infra/*.sh`: the project comes from `PROJECT_ID` or `gcloud config`, the
region defaults to `europe-west3`, and every call is pinned with `CLOUDSDK_CORE_PROJECT`.
Shared helpers are in `_common.sh`. Tools needed: `gcloud`, `bq`, `curl`, `python3` (all
preinstalled in Cloud Shell; `replay_demo.sh` and `backlog_test.sh` need GNU `date`).

```bash
gcloud config set project <YOUR_PROJECT_ID>
bash scripts/ops/setup_monitoring.sh   # once, first, so the other tests show up in the dashboard
bash scripts/ops/replay_demo.sh        # ~5 min
bash scripts/ops/backlog_test.sh       # ~25 min
bash scripts/ops/dlq_inspect.sh        # seconds
```

Recommended order: monitoring, then replay, then backlog (the backlog test makes two alerts
fire, which is useful evidence in its own right). Do not run replay and backlog at the same time.

| Script | Proves | Takes | Changes anything? |
|---|---|---|---|
| `setup_monitoring.sh` | Every failure mode has an alert, plus one health dashboard | ~1 min | Creates or updates 4 alert policies, 1 log metric and 1 dashboard |
| `replay_demo.sh [N]` | Kappa replay works, and the pipeline is idempotent: raw rows go up, deduplicated rows don't | ~3-6 min | Seeks the subscription back N min (default 10) and may enable `retainAckedMessages` |
| `backlog_test.sh [M]` | Nothing is lost while the consumer is down, and the measured catch-up time and throughput | M + ~10 min | Pauses `wiki-processor` for M min (default 10), then restores it |
| `dlq_inspect.sh [N]` | Poison messages are parked rather than lost or retried forever | seconds | Nothing (it does not ack unless you set `ACK=1`) |

---

## 1. `setup_monitoring.sh`: alerts and dashboard

Creates the following, all idempotent (each item is matched by its display name or metric name):

- **Alert policies** from `policies/*.json`:
  - `pubsub_oldest_unacked.json`: oldest unacked message age on `wiki-edits-processor` is above 5 min for 5 min (the `_by_region` metric that Google recommends).
  - `pubsub_dead_letters.json`: `dead_letter_message_count > 0`, or unread messages in `wiki-edits-dlq-inspect`.
  - `run_processor_down.json`: `wiki-processor` has fewer than 1 instance for 5 min, or no instance data for 10 min.
  - `run_5xx.json`: more than 5 HTTP 5xx responses in 5 min from `wiki-processor` or `wiki-dashboard`.
- **Log-based metric** `wiki_processor_bq_errors`, which counts processor log lines with `BigQuery insert failed` or `BigQuery rejected`.
- **Dashboard** "Wikipedia Live Pulse - pipeline health" from `dashboard.json`, with six charts: unacked messages, oldest unacked age, dead letters, instances, CPU p99 and BigQuery write errors. It is created only once. If it already exists it is left as it is.
- **E-mail channel**, but only when you set `NOTIFY_EMAIL=...`. No address is stored in the repo. Without a channel, incidents still show up under Monitoring > Alerting.

Expected output: `created ...` lines on the first run and `updated ...` / `exists ...` on later runs, followed by links to Alerting and the dashboard.

**Screenshots:** the Alerting page listing the 4 policies, and the dashboard (best taken during or after the backlog test).

## 2. `replay_demo.sh`: Kappa replay and idempotency

1. Checks replay prerequisites. `infra/setup.sh` gives the topic 7-day retention and (since 10 Dec 2026) sets `retainAckedMessages` on the subscription. If that setting is off on an older deployment, the script turns it on with `gcloud pubsub subscriptions update wiki-edits-processor --retain-acked-messages`. Per the [replay docs](https://cloud.google.com/pubsub/docs/replay-overview), topic retention alone is enough to replay older acked messages. The subscription setting only keeps messages acked **from the moment it is enabled**. If the topic had no retention, the script would stop and ask you to re-run it after N+1 minutes.
2. Window = Pub/Sub publish time (`publish_ts`) from now−N min to now−2 min. The last 2 minutes are left out because those rows may still be in flight.
3. Counts `silver_edits` rows, distinct `event_id`s and `silver_edits_dedup` rows in the window (BEFORE).
4. Runs `gcloud pubsub subscriptions seek wiki-edits-processor --time=<now−N min>`.
5. Re-counts every 30 s until the raw count stops growing, then prints the table.

Expected output (numbers are illustrative):

```
+-------------------------------------+----------+----------+----------+
| count for the window                |   BEFORE |    AFTER |    DELTA |
+-------------------------------------+----------+----------+----------+
| silver_edits rows (raw)             |     9120 |    18236 |    +9116 |
| silver_edits distinct event_id      |     9118 |     9118 |       +0 |
| silver_edits_dedup rows             |     9104 |     9104 |       +0 |
+-------------------------------------+----------+----------+----------+
PASS: replay re-delivered 9116 rows; deduplicated count unchanged (idempotent).
```

Raw rows roughly double, because BigQuery's `insertId` dedup only covers about one minute. Distinct ids and the dedup view stay the same. The dedup count can be a little lower than the distinct ids because the view also drops `canary` test events. Options: `bash scripts/ops/replay_demo.sh 20`, `SETTLE_MIN=4`, `WAIT_SECONDS=600`. Exit codes: 0 = PASS, 2 = no replay seen, 3 = dedup count changed (re-run with a larger `SETTLE_MIN`).

**Screenshots:** the BEFORE/AFTER table. The subscription's Metrics tab showing the unacked-messages spike right after the seek. Optionally, the dashboard's edits/min chart showing **no** bump, because it reads deduplicated data.

## 3. `backlog_test.sh`: consumer outage and catch-up

**How the pause works:** the script uses Cloud Run **manual scaling** with `gcloud run services update wiki-processor --scaling=0`. The [manual scaling docs](https://cloud.google.com/run/docs/configuring/services/manual-scaling) say: "Specify a value of `0` to disable the service. Specify a value of `auto` to use the default Cloud Run autoscaling behavior." Switching the scaling mode does not create a new revision. These alternatives do **not** work:

- `--min-instances 0` is not a pause. An always-on-CPU pull worker can keep running.
- `--max-instances 0` is invalid.
- Deleting the service throws its configuration away.

On restore, the script runs `--scaling=auto` and then re-applies the exact revision settings it read before the pause, which from `deploy.sh` are `--no-cpu-throttling --min-instances 1 --max-instances 1`. A `trap` restores them on any exit, including Ctrl+C and errors. If you ever need to restore by hand: `gcloud run services update wiki-processor --region europe-west3 --scaling=auto`.

**What it measures:** every 30 s the script reads `subscription/num_undelivered_messages` and `subscription/oldest_unacked_message_age` from the Cloud Monitoring REST API (`curl` + `gcloud auth print-access-token`). The subscription counts as drained when the oldest unacked age is ≤ 60 s (`DRAIN_AGE`). Times come from the metric points, which are sampled every 60 s and arrive 2–4 min late, so the drain time has about 1 min resolution. All samples are written to `backlog_<UTC timestamp>.csv` in the current directory, ready for a chart in the report.

Expected output: one line per sample during the pause (backlog rising by roughly 1–2k messages per minute, depending on Wikipedia traffic), then the drain, then:

```
| paused at (UTC)                | 2026-12-10T09:00:05Z         |
| restored at (UTC)              | 2026-12-10T09:10:07Z         |
| peak backlog (messages)        | 14800                        |
| drained (metric point, UTC)    | 2026-12-10T09:13:00Z         |
| drain time incl. cold start    | 173 s                        |
| catch-up rate (backlog/drain)  | ~85.5 msg/s (+ live stream)  |
```

Options: `bash scripts/ops/backlog_test.sh 15`, `DRAIN_AGE=30`, `MAX_DRAIN_MIN=45`, `OUT_DIR=~/results`. The script exits with code 2 if the subscription was not drained within `MAX_DRAIN_MIN`. The alerts "processor falling behind" and "wiki-processor has no running instance" are expected to fire during the test.

**Screenshots:**

- The summary table.
- The subscription Metrics tab, or the dashboard, showing "Unacked messages" and "Oldest unacked message age" ramping up and then draining.
- Cloud Run > wiki-processor > Metrics showing the instance count going 1 → 0 → 1.
- The incidents under Monitoring > Alerting.
- A chart of the CSV.

## 4. `dlq_inspect.sh`: dead-letter queue

Pulls up to 10 messages (or `bash scripts/ops/dlq_inspect.sh 25`) from `wiki-edits-dlq-inspect` **without acking them**, so they stay in the DLQ. For each message it prints the message id, publish time, delivery attempt and all attributes, including the ones Pub/Sub adds when it dead-letters a message (source subscription, delivery count), plus the first 300 characters of the payload (`PREVIEW=...`). It also prints the DLQ backlog and the last dead-letter count from Cloud Monitoring. `ACK=1` acknowledges, and so removes, the pulled messages. Use it only after they have been fixed or republished (`gcloud pubsub topics publish wiki-edits --message='...'`).

Expected output on a healthy pipeline: `DLQ is empty: no dead-lettered messages to show.`

**Screenshots:** the terminal output. An empty DLQ after days of running is itself evidence that every message was eventually written.
