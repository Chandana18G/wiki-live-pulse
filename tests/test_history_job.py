"""Tests for the PySpark history job (batch/history_job.py) with a local Spark.

Needs PySpark and Java. Without them the tests are SKIPPED, not failed.
Run from the repo root:  python tests/test_history_job.py   (or: pytest tests)
"""
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "batch"))

SKIP_MSG = "skipped: pyspark/Java not available"

if __name__ != "__main__":
    import pytest

    pytest.importorskip("pyspark")


def utc(y, mo, d, h, mi=0):
    return datetime(y, mo, d, h, mi, tzinfo=timezone.utc)


# event_id, ts, wiki, is_bot, ingest_ts
ROWS = [
    # 2026-11-27 10:xx  enwiki: e1 (human) is delivered twice, e2 bot, e3 human
    ("e1", utc(2026, 11, 27, 10, 5), "enwiki", False, utc(2026, 11, 27, 10, 6)),
    ("e1", utc(2026, 11, 27, 10, 5), "enwiki", False, utc(2026, 11, 27, 10, 9)),  # duplicate
    ("e2", utc(2026, 11, 27, 10, 15), "enwiki", True, utc(2026, 11, 27, 10, 16)),
    ("e3", utc(2026, 11, 27, 10, 30), "dewiki", False, utc(2026, 11, 27, 10, 31)),
    # 2026-11-27 11:xx: e4 bot (delivered 3 times), e5 bot, e6 human
    ("e4", utc(2026, 11, 27, 11, 1), "dewiki", True, utc(2026, 11, 27, 11, 3)),
    ("e4", utc(2026, 11, 27, 11, 1), "dewiki", True, utc(2026, 11, 27, 11, 2)),  # earliest
    ("e4", utc(2026, 11, 27, 11, 1), "dewiki", True, utc(2026, 11, 27, 11, 4)),
    ("e5", utc(2026, 11, 27, 11, 20), "enwiki", True, utc(2026, 11, 27, 11, 21)),
    ("e6", utc(2026, 11, 27, 11, 40), "enwiki", False, utc(2026, 11, 27, 11, 41)),
]


def make_spark():
    """Local SparkSession in UTC, or None when PySpark/Java is missing."""
    try:
        from pyspark.sql import SparkSession

        return (
            SparkSession.builder.master("local[1]")
            .appName("test-history-job")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "1")
            .getOrCreate()
        )
    except Exception:  # ImportError, or Java gateway failed to start
        return None


def silver_df(spark):
    from pyspark.sql.types import (BooleanType, StringType, StructField, StructType,
                                   TimestampType)

    schema = StructType([
        StructField("event_id", StringType()),
        StructField("ts", TimestampType()),
        StructField("wiki", StringType()),
        StructField("is_bot", BooleanType()),
        StructField("ingest_ts", TimestampType()),
    ])
    return spark.createDataFrame(ROWS, schema)


if __name__ != "__main__":

    @pytest.fixture(scope="module")
    def spark():
        s = make_spark()
        if s is None:
            pytest.skip(SKIP_MSG)
        yield s
        s.stop()


# ---------------------------------------------------------------- tests
def test_dedupe_keeps_one_row_per_event_with_earliest_ingest(spark):
    import history_job as hj
    from pyspark.sql import functions as F

    # minute computed inside Spark (UTC session), because collect() would turn
    # timestamps into the machine's local time zone (e.g. +05:30 shifts minutes)
    out = hj.dedupe(silver_df(spark)).select(
        "event_id", F.minute("ingest_ts").alias("ingest_minute")
    ).collect()
    assert len(out) == 6
    minutes = {r.event_id: r.ingest_minute for r in out}
    assert sorted(minutes) == ["e1", "e2", "e3", "e4", "e5", "e6"]
    assert minutes["e4"] == 2  # earliest of 3, 2, 4
    assert minutes["e1"] == 6  # earliest of 6, 9


def test_hourly_history_counts_and_bot_share(spark):
    import history_job as hj

    df = hj.hourly_history(hj.dedupe(silver_df(spark)))
    rows = {(r.date, r.hour): r for r in df.collect()}
    assert set(rows) == {(date(2026, 11, 27), 10), (date(2026, 11, 27), 11)}
    h10, h11 = rows[(date(2026, 11, 27), 10)], rows[(date(2026, 11, 27), 11)]
    assert (h10.edits, h10.bot_edits, h10.bot_share_pct) == (3, 1, 33.3)
    assert (h11.edits, h11.bot_edits, h11.bot_share_pct) == (3, 2, 66.7)


def test_wiki_daily_counts_and_bot_share(spark):
    import history_job as hj

    df = hj.wiki_daily(hj.dedupe(silver_df(spark)))
    rows = {(r.date, r.wiki): r for r in df.collect()}
    d = date(2026, 11, 27)
    assert set(rows) == {(d, "enwiki"), (d, "dewiki")}
    # enwiki: e1 human, e2 bot, e5 bot, e6 human -> 4 edits, 50 % bots
    assert (rows[(d, "enwiki")].edits, rows[(d, "enwiki")].bot_share_pct) == (4, 50.0)
    # dewiki: e3 human, e4 bot -> 2 edits, 50 % bots
    assert (rows[(d, "dewiki")].edits, rows[(d, "dewiki")].bot_share_pct) == (2, 50.0)


def test_output_columns_and_types_match_the_contract(spark):
    import history_job as hj

    clean = hj.dedupe(silver_df(spark))
    hourly = [(f.name, f.dataType.simpleString()) for f in hj.hourly_history(clean).schema]
    daily = [(f.name, f.dataType.simpleString()) for f in hj.wiki_daily(clean).schema]
    assert hourly == [("date", "date"), ("hour", "bigint"), ("edits", "bigint"),
                      ("bot_edits", "bigint"), ("bot_share_pct", "double")]
    assert daily == [("date", "date"), ("wiki", "string"), ("edits", "bigint"),
                     ("bot_share_pct", "double")]


def test_cutoff_is_start_of_day_utc(spark):
    import history_job as hj

    assert hj.cutoff_utc(30, now=utc(2026, 11, 30, 15, 45)) == utc(2026, 10, 31, 0)


if __name__ == "__main__":
    session = make_spark()
    if session is None:
        print(SKIP_MSG)
        sys.exit(0)
    tests = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    for t in tests:
        t(session)
        print("ok ", t.__name__)
    session.stop()
    print(f"{len(tests)} tests passed")
