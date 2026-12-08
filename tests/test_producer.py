"""Tests for the producer's event filter (no network, no GCP).

Run from the repo root:  python tests/test_producer.py   (or: pytest tests)
"""
import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))
os.environ["DRY_RUN"] = "1"

import producer  # noqa: E402

SAMPLE = ROOT / "data" / "sample" / "sample_events.jsonl"


def sample_event():
    return json.loads(SAMPLE.read_text(encoding="utf-8").splitlines()[0])


def test_real_edit_is_kept():
    assert producer.wanted(sample_event())


def test_non_edit_is_dropped():
    event = sample_event()
    event["type"] = "log"
    assert not producer.wanted(event)


def test_canary_event_is_dropped_and_counted():
    before = producer.stats["skipped_canary"]
    event = sample_event()
    event["meta"]["domain"] = "canary"
    assert not producer.wanted(event)
    assert producer.stats["skipped_canary"] == before + 1


if __name__ == "__main__":
    tests = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    for t in tests:
        t()
        print("ok ", t.__name__)
    print(f"{len(tests)} tests passed")
