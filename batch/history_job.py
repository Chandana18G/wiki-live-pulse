"""Wikipedia Live Pulse - history batch job (PySpark, runs on Dataproc Serverless).

The streaming part (processor -> silver -> gold views) answers "what is happening
right now". This batch job answers "what happened over the last weeks": it reads
the stored silver edits once, aggregates them and writes two small history tables
the dashboard can read cheaply.

Input   <project>.<dataset>.silver_edits   (partitioned by DATE(ts))
Output  <project>.<dataset>.gold_hourly_history  (date, hour, edits, bot_edits, bot_share_pct)
        <project>.<dataset>.gold_wiki_daily      (date, wiki, edits, bot_share_pct)

All dates and hours are UTC (the Spark session time zone is forced to UTC).

Why dedup?  Pub/Sub delivers at-least-once, so the same edit (same event_id) can
land in silver more than once. We keep the copy with the earliest ingest_ts, the
same rule as the wiki.silver_edits_dedup view in sql/02_gold_views.sql.

Why a partition filter?  silver_edits is partitioned by DATE(ts). The filter on ts
is pushed down to the BigQuery Storage Read API, so only the last --days
partitions are read (cost and time grow with days, not with the whole table).

Run:  see batch/run_history.sh (submits this file to Dataproc Serverless).
The pure transformation functions (dedupe, hourly_history, wiki_daily) take and
return DataFrames, so tests/test_history_job.py can test them with a local Spark.
"""
import argparse
from datetime import datetime, time, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

HOURLY_TABLE = "gold_hourly_history"
WIKI_DAILY_TABLE = "gold_wiki_daily"


# ---------------------------------------------------------------- transformations
def dedupe(df: DataFrame) -> DataFrame:
    """One row per event_id: keep the copy with the earliest ingest_ts.

    Pub/Sub is at-least-once, so a redelivered message becomes a second silver
    row with the same event_id (and a later ingest_ts). Ties and NULL ingest_ts
    are broken deterministically (NULLs last, then by ts).
    """
    w = Window.partitionBy("event_id").orderBy(
        F.col("ingest_ts").asc_nulls_last(), F.col("ts").asc_nulls_last()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def _bot_share_pct(bot_col: str, total_col: str):
    """Bot share in percent, rounded to 1 decimal, as DOUBLE (BigQuery FLOAT64)."""
    return F.round(F.col(bot_col) * 100.0 / F.col(total_col), 1).cast("double")


def _bot_flag():
    """1 for a bot edit, 0 otherwise (NULL is_bot counts as human, like COUNTIF)."""
    return F.when(F.col("is_bot"), F.lit(1)).otherwise(F.lit(0))


def hourly_history(df: DataFrame) -> DataFrame:
    """Edits and bot share per UTC date + hour (one row per date+hour).

    Contract: date DATE, hour INT64 (0-23), edits INT64, bot_edits INT64,
    bot_share_pct FLOAT64 (1 decimal). Expects deduplicated input.
    """
    return (
        df.withColumn("date", F.to_date(F.col("ts")))
        .withColumn("hour", F.hour(F.col("ts")))
        .groupBy("date", "hour")
        .agg(F.count(F.lit(1)).alias("edits"), F.sum(_bot_flag()).alias("bot_edits"))
        .select(
            F.col("date").cast("date").alias("date"),
            F.col("hour").cast("long").alias("hour"),
            F.col("edits").cast("long").alias("edits"),
            F.col("bot_edits").cast("long").alias("bot_edits"),
            _bot_share_pct("bot_edits", "edits").alias("bot_share_pct"),
        )
    )


def wiki_daily(df: DataFrame) -> DataFrame:
    """Edits and bot share per UTC date + wiki (one row per date+wiki).

    Contract: date DATE, wiki STRING, edits INT64, bot_share_pct FLOAT64
    (1 decimal). Expects deduplicated input.
    """
    return (
        df.withColumn("date", F.to_date(F.col("ts")))
        .groupBy("date", "wiki")
        .agg(F.count(F.lit(1)).alias("edits"), F.sum(_bot_flag()).alias("bot_edits"))
        .select(
            F.col("date").cast("date").alias("date"),
            F.col("wiki").cast("string").alias("wiki"),
            F.col("edits").cast("long").alias("edits"),
            _bot_share_pct("bot_edits", "edits").alias("bot_share_pct"),
        )
    )


# ---------------------------------------------------------------- I/O
def cutoff_utc(days: int, now: datetime | None = None) -> datetime:
    """Start (00:00 UTC) of the day `days` days ago: we read whole days only.

    Same window as sql/03_history.sql: ts >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL days DAY)).
    """
    now = now or datetime.now(timezone.utc)
    start_day = now.astimezone(timezone.utc).date() - timedelta(days=days)
    return datetime.combine(start_day, time(0, 0), tzinfo=timezone.utc)


def read_silver(spark: SparkSession, project: str, dataset: str, days: int) -> DataFrame:
    """Read only the columns and the partitions we need from silver_edits.

    The "filter" option is sent to the BigQuery Storage Read API as a row
    restriction on the partition column ts, so BigQuery prunes old partitions.
    """
    cutoff = cutoff_utc(days)
    cutoff_sql = cutoff.strftime("%Y-%m-%d %H:%M:%S")
    return (
        spark.read.format("bigquery")
        .option("table", f"{project}.{dataset}.silver_edits")
        # partition pruning on ts, and drop Wikimedia test ("canary") events
        .option("filter", f"ts >= TIMESTAMP '{cutoff_sql} UTC' AND (domain IS NULL OR domain != 'canary')")
        .load()
        .select("event_id", "ts", "wiki", "is_bot", "ingest_ts")
    )


def write_table(df: DataFrame, project: str, dataset: str, table: str, temp_bucket: str) -> None:
    """Overwrite a BigQuery table (indirect write: Spark -> GCS temp files -> BigQuery load)."""
    (
        df.write.format("bigquery")
        .option("table", f"{project}.{dataset}.{table}")
        .option("temporaryGcsBucket", temp_bucket)
        .mode("overwrite")
        .save()
    )


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Wikipedia Live Pulse history batch job")
    p.add_argument("--project", required=True, help="GCP project id")
    p.add_argument("--dataset", default="wiki", help="BigQuery dataset (default: wiki)")
    p.add_argument("--temp-bucket", required=True,
                   help="GCS bucket name for the BigQuery connector's indirect write")
    p.add_argument("--days", type=int, default=30, help="days of silver to read (default: 30)")
    args = p.parse_args(argv)
    if args.days < 1:
        p.error("--days must be >= 1")
    args.temp_bucket = args.temp_bucket.removeprefix("gs://").rstrip("/")
    return args


def main(argv=None) -> None:
    args = parse_args(argv)
    spark = (
        SparkSession.builder.appName("wiki-live-pulse-history")
        .config("spark.sql.session.timeZone", "UTC")  # hours and dates in UTC
        .getOrCreate()
    )

    silver = dedupe(read_silver(spark, args.project, args.dataset, args.days)).cache()
    hourly = hourly_history(silver).cache()
    daily = wiki_daily(silver).cache()

    write_table(hourly, args.project, args.dataset, HOURLY_TABLE, args.temp_bucket)
    write_table(daily, args.project, args.dataset, WIKI_DAILY_TABLE, args.temp_bucket)

    print(f"read window: last {args.days} days (ts >= {cutoff_utc(args.days).isoformat()})")
    print(f"silver edits after dedup: {silver.count()}")
    print(f"{args.dataset}.{HOURLY_TABLE}: {hourly.count()} rows")
    print(f"{args.dataset}.{WIKI_DAILY_TABLE}: {daily.count()} rows")
    spark.stop()


if __name__ == "__main__":
    main()
