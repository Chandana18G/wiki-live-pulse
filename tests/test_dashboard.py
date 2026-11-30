"""Tests for dashboard/data.py in demo mode (no GCP, no streamlit needed; needs pandas).

Run from the repo root:  python tests/test_dashboard.py   (or: pytest tests)
"""
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dashboard"))
os.environ["DEMO_MODE"] = "1"

try:
    import pandas as pd  # noqa: F401
except ImportError:  # pragma: no cover
    pd = None
    if __name__ != "__main__":
        import pytest

        pytest.skip("pandas not installed (pip install -r dashboard/requirements.txt)",
                    allow_module_level=True)

if pd is not None:
    import data  # noqa: E402


def test_demo_mode_does_not_import_bigquery_or_streamlit():
    # Fresh interpreter, so other test files' imports don't interfere.
    code = (
        "import sys; import data; data.edits_per_minute(); data.hourly_history(); "
        "bad = [m for m in ('google.cloud.bigquery', 'streamlit') if m in sys.modules]; "
        "print(bad); sys.exit(1 if bad else 0)"
    )
    env = dict(os.environ, DEMO_MODE="1")
    r = subprocess.run([sys.executable, "-c", code], cwd=ROOT / "dashboard", env=env,
                       capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_edits_per_minute_matches_contract():
    df = data.edits_per_minute(60)
    assert list(df.columns) == data.COLUMNS["gold_edits_per_minute"]
    assert 55 <= len(df) <= 61
    assert str(df["minute"].dt.tz) == "UTC"
    assert (df["edits"] == df["bot_edits"] + df["human_edits"]).all()
    assert df["minute"].is_monotonic_increasing


def test_rate_and_bot_share_are_plausible():
    df = data.edits_per_minute(24 * 60)
    per_sec = df["edits"].mean() / 60
    assert 10 <= per_sec <= 20, per_sec
    share = 100 * df["bot_edits"].sum() / df["edits"].sum()
    assert 40 <= share <= 56, share
    hourly = data.bot_share_hourly()
    assert list(hourly.columns) == data.COLUMNS["gold_bot_share_hourly"]
    assert hourly["bot_share_pct"].between(25, 75).all()


def test_spikes_present_and_in_live_window():
    s = data.spikes(24)
    assert list(s.columns) == data.COLUMNS["gold_spikes"]
    assert s["is_spike"].dtype == bool
    spikes = s[s["is_spike"]]
    assert len(spikes) >= 2
    assert (spikes["z_score"] > 3).all()
    last_hour = s["minute"].max() - pd.Timedelta(minutes=60)
    assert (spikes["minute"] > last_hour).any(), "a spike should be visible on the Live chart"


def test_top_pages_matches_contract():
    df = data.top_pages_1h()
    assert list(df.columns) == data.COLUMNS["gold_top_pages_1h"]
    assert len(df) == 10
    assert df["edits"].is_monotonic_decreasing
    assert (df["bot_edits"] <= df["edits"]).all()


def test_history_tables_match_contract():
    h = data.hourly_history()
    assert list(h.columns) == data.COLUMNS["gold_hourly_history"]
    assert h["date"].nunique() >= 5
    assert h["hour"].between(0, 23).all()
    w = data.wiki_daily()
    assert list(w.columns) == data.COLUMNS["gold_wiki_daily"]
    assert {"enwiki", "dewiki", "commonswiki", "wikidatawiki"} <= set(w["wiki"])
    rhythm = data.daily_rhythm(h)
    assert len(rhythm) == 24
    assert rhythm["avg_edits"].max() > rhythm["avg_edits"].min()  # a daily rhythm exists


def test_kpis():
    epm = data.edits_per_minute(60)
    k = data.kpis(epm, data.spikes(24))
    assert k["edits_last_minute"] > 0
    assert 5 <= k["edits_per_sec"] <= 30
    assert 0 <= k["bot_share_pct"] <= 100
    assert k["spikes_24h"] >= 2
    empty = data.kpis(epm.iloc[0:0], None)
    assert empty["edits_last_minute"] is None and empty["spikes_24h"] == 0


def test_page_url():
    assert data.page_url("enwiki", "Main Page") == "https://en.wikipedia.org/wiki/Main_Page"
    assert data.page_url("wikidatawiki", "Q42") == "https://www.wikidata.org/wiki/Q42"
    assert data.page_url("dewiktionary", "Haus") == "https://de.wiktionary.org/wiki/Haus"
    assert data.page_url("", "x") is None


if __name__ == "__main__":
    if pd is None:
        print("SKIPPED: pandas not installed (pip install -r dashboard/requirements.txt)")
        sys.exit(0)
    tests = [v for k, v in sorted(globals().items()) if k.startswith("test_") and callable(v)]
    for t in tests:
        t()
        print(f"ok  {t.__name__}")
    print(f"\n{len(tests)} tests passed")
