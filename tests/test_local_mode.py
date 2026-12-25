"""Local live mode (LOCAL_DB): the processor writes to SQLite, the dashboard reads it. No GCP needed."""
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

pytest.importorskip("pandas")

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "processor"))
sys.path.insert(0, str(ROOT / "dashboard"))
os.environ.setdefault("DRY_RUN", "1")

import data  # noqa: E402
import processor  # noqa: E402
from transform import to_bronze, to_silver  # noqa: E402


def make_event(event_id, when, bot):
    return {
        "meta": {"id": event_id, "dt": when.isoformat().replace("+00:00", "Z"), "domain": "en.wikipedia.org"},
        "type": "edit", "wiki": "enwiki", "title": "Berlin", "namespace": 0, "bot": bot, "minor": False,
        "length": {"old": 100, "new": 110}, "revision": {"new": 1}, "user": "SomeUser",
    }


@pytest.fixture
def local_db(tmp_path, monkeypatch):
    path = tmp_path / "wiki.db"
    monkeypatch.setenv("LOCAL_DB", str(path))
    monkeypatch.setenv("DEMO_MODE", "0")
    return path


def test_no_data_yet_is_not_an_error(local_db):
    assert data.edits_per_minute().empty
    assert data.top_pages_1h().empty
    assert data.spikes().empty
    assert data.hourly_history() is None


def test_rows_reach_the_dashboard_and_duplicates_count_once(local_db):
    when = datetime.now(timezone.utc) - timedelta(minutes=5)
    now = datetime.now(timezone.utc).isoformat()
    # "a" is delivered twice, as Pub/Sub may do.
    events = [make_event("a", when, True), make_event("b", when, False), make_event("a", when, True)]
    sink = processor.LocalSink(str(local_db))
    failed = sink.write([to_bronze(e, now) for e in events], [to_silver(e, now) for e in events], [0, 1, 2])
    sink.db.close()
    assert failed == set()

    minutes = data.edits_per_minute()
    assert (minutes["edits"].sum(), minutes["bot_edits"].sum(), minutes["human_edits"].sum()) == (2, 1, 1)
    top = data.top_pages_1h()
    assert (top.loc[0, "title"], top.loc[0, "edits"], top.loc[0, "net_bytes"]) == ("Berlin", 2, 20)


def test_failed_write_returns_all_positions(local_db):
    sink = processor.LocalSink(str(local_db))
    sink.db.close()
    now = datetime.now(timezone.utc).isoformat()
    e = make_event("a", datetime.now(timezone.utc), False)
    assert sink.write([to_bronze(e, now)], [to_silver(e, now)], [0]) == {0}  # -> nack, redelivered
