# ADR 0004: BigQuery medallion layers instead of a GCS data lake

- **Status:** Accepted
- **Date:** December 2026
- **Deciders:** Chandana, Dinesh

## Context

We need storage that:

- keeps the raw events, so data can be reprocessed ([ADR 0001](0001-kappa-over-lambda.md));
- holds a clean, typed table for analysis;
- answers dashboard queries over the last minutes and hours in about a second;
- stays cheap at about 56 GiB of raw JSON per month.

The **medallion** pattern organises data into bronze (raw), silver (cleaned) and gold
(business-level aggregates) [1]. It comes from the lakehouse world, where the layers are files in
object storage with a table format such as Delta Lake [2], [3]. The question is where the layers
should live.

## Decision

Keep **all three layers in one BigQuery dataset `wiki`** (location `europe-west3`):

| Layer | Object | Design |
|---|---|---|
| Bronze | `bronze_events` | `event_id`, `ingest_ts`, raw `payload` JSON string. Partitioned by `DATE(ingest_ts)`, partitions expire after 30 days. |
| Silver | `silver_edits` | One typed row per edit, no user names. Partitioned by `DATE(ts)` (event time), clustered by `wiki, is_bot`. |
| Gold | views `silver_edits_dedup`, `gold_edits_per_minute`, `gold_bot_share_hourly`, `gold_top_pages_1h`, `gold_spikes` | SQL views, each filtered on `ts`, so only recent partitions are scanned. |
| Gold (batch) | tables `gold_hourly_history`, `gold_wiki_daily` | Written by the history job ([ADR 0007](0007-dataproc-serverless-for-history.md)). |

## Consequences

Positive:
- **One engine for everything.** Streaming inserts land in bronze and silver and are queryable
  within seconds. Gold is plain SQL. No file compaction, no table format, no metastore.
- **Cheap at this scale.** Storage for one month of bronze plus silver is roughly 67 GiB, about
  $1.30 per month after the 10 GiB free tier [4]. Partition pruning and the time filter in every
  view keep dashboard queries well inside the 1 TiB per month free query tier [5], [6].
- **Gold views are always fresh.** No scheduled job has to run before the dashboard sees new
  data.
- **Privacy by design.** User names exist only in bronze (raw JSON) and disappear after 30 days.
  Silver and gold never contain them.
- Columnar storage and the Dremel execution model make aggregations over millions of rows
  fast [7].

Negative / trade-offs:
- **Views recompute on every query.** Each dashboard refresh re-runs the dedup window and the
  aggregation. This is fine for a few viewers; for many viewers, materialized views or small
  scheduled tables would be cheaper.
- **Raw data in a proprietary store.** Bronze cannot be read by Spark or other engines without
  the BigQuery connector (the history job uses it). A GCS copy in an open format would be more
  portable.
- Bronze as a JSON `STRING` is flexible (new upstream fields are never lost) but needs
  `JSON_VALUE` parsing to query.
- Storage grows linearly. The 30-day bronze expiry caps it; silver has no expiry yet.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| **GCS data lake** (raw JSON or Parquet files, queried by Spark or BigQuery external / BigLake tables) | Cheaper per GiB for cold data and open formats, but at 56 GiB per month the saving is around a dollar. Streaming small events into files creates many small files that need compaction, and freshness becomes minutes. Adds a second storage system to secure and explain. |
| **Lakehouse table format** (Delta Lake, Apache Iceberg on GCS) | ACID tables on object storage [3] are the right choice for multi-engine, petabyte data. Here they add a format, a catalog and compaction jobs with no benefit for one engine and small data. |
| **Operational database** (Cloud SQL, Firestore) | Good for point lookups, poor for scanning and aggregating millions of rows. Would need a separate warehouse for analysis anyway. |
| **Only silver, no bronze** | Saves storage, but then a bug in `transform.py` would permanently lose information. Bronze is the replay source of last resort. |

## References

1. Databricks, "What is the medallion lakehouse architecture?" https://docs.databricks.com/aws/en/lakehouse/medallion
2. M. Armbrust, A. Ghodsi, R. Xin, M. Zaharia, "Lakehouse: A new generation of open platforms that unify data warehousing and advanced analytics," CIDR 2021.
3. M. Armbrust et al., "Delta Lake: High-performance ACID table storage over cloud object stores," *Proc. VLDB Endow.*, vol. 13, no. 12, 2020.
4. Google Cloud, "BigQuery pricing." https://cloud.google.com/bigquery/pricing
5. Google Cloud, "Introduction to partitioned tables." https://docs.cloud.google.com/bigquery/docs/partitioned-tables
6. Google Cloud, "Introduction to clustered tables." https://docs.cloud.google.com/bigquery/docs/clustered-tables
7. S. Melnik et al., "Dremel: Interactive analysis of web-scale datasets," *Proc. VLDB Endow.*, vol. 3, 2010, doi: 10.14778/1920841.1920886.
