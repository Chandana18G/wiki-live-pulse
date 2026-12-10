"""Tests for the processor's batching and ack logic (no GCP needed).

Run from the repo root:  python tests/test_processor.py   (or: pytest tests)
"""
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "processor"))
os.environ["DRY_RUN"] = "1"

import processor  # noqa: E402

SAMPLE = ROOT / "data" / "sample" / "sample_events.jsonl"


class FakeMessage:
    def __init__(self, data: bytes, publish_time=None):
        self.data = data
        self.publish_time = publish_time
        self.state = None

    def ack(self):
        self.state = "ack"

    def nack(self):
        self.state = "nack"


class FakeSink:
    """ok=True: everything stored; ok=False: whole request fails;
    fail_ids: only rows with these event ids are rejected."""

    def __init__(self, ok=True, fail_ids=()):
        self.ok = ok
        self.fail_ids = set(fail_ids)
        self.calls = []

    def write(self, bronze, silver, silver_pos):
        self.calls.append((list(bronze), list(silver)))
        if not self.ok:
            return set(range(len(bronze)))
        return {i for i, row in enumerate(bronze) if row["event_id"] in self.fail_ids}


def sample_lines():
    return [l.encode("utf-8") for l in SAMPLE.read_text(encoding="utf-8").splitlines() if l]


def test_messages_are_acked_only_after_a_successful_write():
    sink = FakeSink(ok=True)
    b = processor.Batcher(sink)
    msgs = [FakeMessage(raw) for raw in sample_lines()[:5]]
    for m in msgs:
        processor.handle(m.data, b, m)
    assert all(m.state is None for m in msgs), "nothing acked before the flush"
    b.flush()
    assert all(m.state == "ack" for m in msgs)
    bronze, silver = sink.calls[0]
    assert len(bronze) == 5 and len(silver) == 5


def test_failed_write_nacks_so_pubsub_redelivers():
    b = processor.Batcher(FakeSink(ok=False))
    m = FakeMessage(sample_lines()[0])
    processor.handle(m.data, b, m)
    b.flush()
    assert m.state == "nack"


def test_malformed_message_is_acked_and_not_written():
    sink = FakeSink()
    b = processor.Batcher(sink)
    m = FakeMessage(b"{not json")
    processor.handle(m.data, b, m)
    b.flush()
    assert m.state == "ack" and sink.calls == []


def test_non_edit_goes_to_bronze_only():
    sink = FakeSink()
    b = processor.Batcher(sink)
    m = FakeMessage(json.dumps({"type": "log", "meta": {"id": "x1"}}).encode())
    processor.handle(m.data, b, m)
    b.flush()
    bronze, silver = sink.calls[0]
    assert len(bronze) == 1 and silver == [] and m.state == "ack"


def test_batch_flushes_automatically_when_full():
    sink = FakeSink()
    b = processor.Batcher(sink)
    old = processor.BATCH_SIZE
    processor.BATCH_SIZE = 10
    try:
        for raw in sample_lines()[:25]:
            processor.handle(raw, b, FakeMessage(raw))
    finally:
        processor.BATCH_SIZE = old
    assert [len(c[0]) for c in sink.calls] == [10, 10]  # 5 still waiting for the timer


def test_only_the_rejected_row_is_nacked():
    lines = sample_lines()[:4]
    bad_id = json.loads(lines[1])["meta"]["id"]
    b = processor.Batcher(FakeSink(fail_ids={bad_id}))
    msgs = [FakeMessage(raw) for raw in lines]
    for m in msgs:
        processor.handle(m.data, b, m)
    b.flush()
    assert [m.state for m in msgs] == ["ack", "nack", "ack", "ack"]


def test_publish_time_is_stored_in_silver_as_utc():
    sink = FakeSink()
    b = processor.Batcher(sink)
    published = datetime(2026, 12, 8, 9, 0, 1, 250000, tzinfo=timezone.utc)
    m = FakeMessage(sample_lines()[0], publish_time=published)
    processor.handle(m.data, b, m)
    b.flush()
    _, silver = sink.calls[0]
    assert silver[0]["publish_ts"] == "2026-12-08T09:00:01.250000+00:00"


def test_canary_event_goes_to_bronze_only():
    sink = FakeSink()
    b = processor.Batcher(sink)
    event = json.loads(sample_lines()[0])
    event["meta"]["domain"] = "canary"
    m = FakeMessage(json.dumps(event).encode())
    processor.handle(m.data, b, m)
    b.flush()
    bronze, silver = sink.calls[0]
    assert len(bronze) == 1 and silver == [] and m.state == "ack"


if __name__ == "__main__":
    tests = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    for t in tests:
        t()
        print("ok ", t.__name__)
    print(f"{len(tests)} tests passed")


class _FakeBQ:
    """Fake bigquery.Client: returns the given row errors per table, or raises."""

    def __init__(self, bronze_errors=(), silver_errors=(), silver_raises=False):
        self.bronze_errors, self.silver_errors = list(bronze_errors), list(silver_errors)
        self.silver_raises = silver_raises

    def insert_rows_json(self, table, rows, row_ids=None, skip_invalid_rows=False):
        assert skip_invalid_rows and row_ids == [r["event_id"] for r in rows]
        if table.endswith("silver"):
            if self.silver_raises:
                raise RuntimeError("BigQuery unavailable")
            return self.silver_errors
        return self.bronze_errors


def _real_sink(client):
    sink = object.__new__(processor.Sink)  # skip __init__ (no cloud)
    sink.client, sink.bronze, sink.silver = client, "p.wiki.bronze", "p.wiki.silver"
    return sink


def test_real_sink_maps_a_rejected_silver_row_back_to_its_message():
    # bronze positions: 0 = non-edit (no silver row), 1 and 2 = edits
    bronze = [{"event_id": "a"}, {"event_id": "b"}, {"event_id": "c"}]
    silver = [{"event_id": "b"}, {"event_id": "c"}]
    sink = _real_sink(_FakeBQ(silver_errors=[{"index": 1, "errors": ["bad"]}]))
    assert sink.write(bronze, silver, silver_pos=[1, 2]) == {2}


def test_real_sink_fails_the_whole_batch_if_silver_raises_after_bronze():
    bronze = [{"event_id": "a"}, {"event_id": "b"}]
    sink = _real_sink(_FakeBQ(silver_raises=True))
    assert sink.write(bronze, [{"event_id": "b"}], silver_pos=[1]) == {0, 1}


def test_ensure_subscription_waits_for_the_topic_then_creates_it(monkeypatch):
    # CI has no Google libraries: provide a stand-in google.api_core.exceptions module.
    import types

    class NotFound(Exception):
        pass

    class AlreadyExists(Exception):
        pass

    exc = types.ModuleType("google.api_core.exceptions")
    exc.NotFound, exc.AlreadyExists = NotFound, AlreadyExists
    api_core = types.ModuleType("google.api_core")
    api_core.exceptions = exc
    google = types.ModuleType("google")
    google.api_core = api_core
    for name, mod in {"google": google, "google.api_core": api_core,
                      "google.api_core.exceptions": exc}.items():
        monkeypatch.setitem(sys.modules, name, mod)

    class FakeSubscriber:
        calls = 0

        def create_subscription(self, name, topic):
            FakeSubscriber.calls += 1
            if FakeSubscriber.calls < 3:
                raise NotFound("topic not yet created")

    processor.ensure_subscription(FakeSubscriber(), "projects/p/subscriptions/s", wait=0)
    assert FakeSubscriber.calls == 3
