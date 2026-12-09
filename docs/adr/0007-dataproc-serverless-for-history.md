# ADR 0007: PySpark on Dataproc Serverless for the history tables, with scheduled SQL as the fallback

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

The live gold views answer "what is happening now" (last hour, last 24 hours). The project also
wants a longer view: edits per hour and bot share over the last 30 days, and edits per wiki per
day. Recomputing these from silver on every dashboard load would scan 30 days of partitions each
time.

So we want two small precomputed tables, `gold_hourly_history` and `gold_wiki_daily`, refreshed
now and then. The course also asks us to show a distributed batch framework, and Spark is the
standard one [1], [2].

The output must use the same dedup rule as the live views (one row per `event_id`, earliest
`ingest_ts`), because silver can contain duplicates
([ADR 0005](0005-legacy-streaming-insert-with-view-level-dedup.md)).

## Decision

- Implement the job in **PySpark** (`batch/history_job.py`). The transformations `dedupe`,
  `hourly_history` and `wiki_daily` are pure DataFrame functions with a local test
  (`tests/test_history_job.py`).
- Run it on **Dataproc Serverless** (`batch/run_history.sh`, `gcloud dataproc batches submit
  pyspark`), runtime pinned to 2.2, which ships the spark-bigquery connector [3].
- Read silver through the BigQuery Storage Read API with a partition filter on `ts`, so only the
  last `--days` partitions are read. Write via a temp GCS bucket (indirect write).
- Run it **on demand**, not on a schedule.
- Keep **`sql/03_history.sql`** as an equivalent pure-SQL version with the same tables, columns
  and types. It can run as a BigQuery scheduled query if Spark is not wanted.

This is analysis on the warehouse, not a Lambda batch layer
([ADR 0001](0001-kappa-over-lambda.md)).

## Consequences

Positive:
- **No cluster to manage.** Dataproc Serverless starts executors for one job and removes them
  afterwards; there is nothing to size or forget to delete.
- **Pay per run.** Billing is per second with a 1-minute minimum and a minimum of 12 DCUs per
  batch [4]. At $0.077307 per DCU-hour in Frankfurt, a 10-minute run costs about
  12 x (10/60) x $0.0773 = **$0.15**; even daily that is under $5 per month.
- **Scales with data.** The same code works for 30 days or a year; Spark parallelises the read
  and aggregation.
- Testable transformation code in Python, separate from the I/O.

Negative / trade-offs:
- **Overkill for today's size.** 30 days of silver is tens of millions of small rows; BigQuery
  itself does this in seconds. The SQL version is cheaper and simpler, and the PySpark job mainly
  shows the batch framework.
- **Start-up time.** A serverless batch takes about a minute or more to start, far slower than a
  SQL query.
- **More setup.** The job needs Private Google Access on the `default` subnet, a temp bucket, and
  BigQuery roles for the Compute Engine default service account (`infra/setup.sh` grants them).
  That account is broader than ideal; a dedicated Dataproc service account would be tighter.
- **Not scheduled.** History tables are only as fresh as the last manual run.
- Two implementations (PySpark and SQL) must be kept in sync; the column contract in
  `dashboard/data.py` and the tests guard this.

## Alternatives considered

| Option | Why not chosen as the main path |
|---|---|
| **BigQuery scheduled query** (`sql/03_history.sql`) | Cheapest and simplest: one SQL file, no cluster, no bucket. Kept as the documented fallback. Not the main path because it does not show a distributed batch framework, which the course asks for. |
| **Dataproc cluster** (classic, VM-based) | Must be created, sized and deleted; billed while idle. Serverless removes this. |
| **Dataflow batch (Beam)** | Would also work, but adds a second framework next to Spark with no benefit. |
| **Materialized views** | Good for incremental aggregates, but restrictions on window functions make the dedup rule hard to express. |
| **Compute in the dashboard** | Would scan 30 days on every page load. Slow and costly. |

## References

1. M. Zaharia et al., "Apache Spark: A unified engine for big data processing," *Commun. ACM*, vol. 59, no. 11, 2016, doi: 10.1145/2934664.
2. M. Armbrust et al., "Spark SQL: Relational data processing in Spark," SIGMOD 2015, doi: 10.1145/2723372.2742797.
3. Google Cloud, "Serverless for Apache Spark overview." https://docs.cloud.google.com/managed-spark/docs/serverless-overview
4. Google Cloud, "Dataproc Serverless pricing." https://cloud.google.com/dataproc-serverless/pricing
