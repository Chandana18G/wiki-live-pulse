"""Data access for the dashboard: every function returns a pandas DataFrame.

Two sources behind one interface:
- BigQuery (default): reads only the small gold views/tables, always with explicit columns.
- Demo mode (DEMO_MODE=1): seeded, realistic fake data, no GCP needed
  (for local runs, screenshots and tests).
- Local mode (LOCAL_DB=path): real live data that the processor writes to a SQLite
  file on this computer (docker-compose.live.yml). The SQL below mirrors the gold views.

This module does not import streamlit (so tests can import it); caching lives in app.py.
google.cloud.bigquery is imported lazily, only when BigQuery is actually used.
"""
import os
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

PROJECT_ID = os.getenv("PROJECT_ID", "")
DATASET = os.getenv("BQ_DATASET", "wiki")

# Column contract of the gold layer (sql/02_gold_views.sql) and the PySpark history job.
COLUMNS = {
    "gold_edits_per_minute": ["minute", "edits", "bot_edits", "human_edits"],
    "gold_bot_share_hourly": ["hour", "edits", "bot_share_pct"],
    "gold_top_pages_1h": ["wiki", "title", "edits", "bot_edits", "net_bytes"],
    "gold_spikes": ["minute", "edits", "mean_prev_60", "z_score", "is_spike"],
    "gold_hourly_history": ["date", "hour", "edits", "bot_edits", "bot_share_pct"],
    "gold_wiki_daily": ["date", "wiki", "edits", "bot_share_pct"],
}

DEMO_SEED = 42
DEMO_EDITS_PER_MINUTE = 900      # ~15 edits/sec, like the real recentchange stream
DEMO_BOT_SHARE = 0.48
DEMO_HISTORY_DAYS = 7
DEMO_SPIKES_MIN_AGO = (18, 9 * 60 + 5)   # one spike in the live hour, one earlier today


def demo_mode() -> bool:
    return os.getenv("DEMO_MODE", "0").strip().lower() in ("1", "true", "yes")


def local_mode() -> bool:
    return bool(os.getenv("LOCAL_DB", "")) and not demo_mode()


def source_label() -> str:
    if demo_mode():
        return "demo data (DEMO_MODE=1)"
    if local_mode():
        return f"local SQLite {os.getenv('LOCAL_DB')} (live Wikipedia stream, processed on this computer)"
    return f"BigQuery {PROJECT_ID or '(default project)'}.{DATASET}"


# ---------------------------------------------------------------------------
# Public interface
# ---------------------------------------------------------------------------

def edits_per_minute(minutes: int = 60) -> pd.DataFrame:
    """Edits per minute (bots vs humans) for the last `minutes` minutes, oldest first."""
    if demo_mode():
        df = _demo_minutes()
        return df[df["minute"] >= _now_minute() - timedelta(minutes=minutes)].reset_index(drop=True)
    if local_mode():
        return _local_minutes(timedelta(minutes=minutes))
    return _query(
        f"""
        SELECT minute, edits, bot_edits, human_edits
        FROM {_table('gold_edits_per_minute')}
        WHERE minute >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(minutes)} MINUTE)
        ORDER BY minute
        """
    )


def bot_share_hourly() -> pd.DataFrame:
    """Edits and bot share per hour, last 24 hours, oldest first."""
    if demo_mode() or local_mode():
        m = _demo_minutes() if demo_mode() else _local_minutes(timedelta(hours=24))
        if m.empty:
            return pd.DataFrame(columns=COLUMNS["gold_bot_share_hourly"])
        g = m.groupby(m["minute"].dt.floor("h")).agg(edits=("edits", "sum"), bot=("bot_edits", "sum"))
        g["bot_share_pct"] = (100 * g["bot"] / g["edits"]).round(1)
        return g.reset_index().rename(columns={"minute": "hour"})[COLUMNS["gold_bot_share_hourly"]]
    return _query(
        f"""
        SELECT hour, edits, bot_share_pct
        FROM {_table('gold_bot_share_hourly')}
        ORDER BY hour
        """
    )


def top_pages_1h() -> pd.DataFrame:
    """Top 10 most-edited articles in the last hour."""
    if demo_mode():
        return _demo_top_pages()
    if local_mode():
        return _local_top_pages()
    return _query(
        f"""
        SELECT wiki, title, edits, bot_edits, net_bytes
        FROM {_table('gold_top_pages_1h')}
        ORDER BY edits DESC
        LIMIT 10
        """
    )


def spikes(hours: int = 24) -> pd.DataFrame:
    """Per-minute z-scores for the last `hours` hours (is_spike = z > 3), oldest first."""
    if demo_mode() or local_mode():
        # One extra hour so the first minutes of the 24 h have a full 60-minute baseline.
        m = _demo_minutes(hours_back=hours + 1) if demo_mode() else _local_minutes(timedelta(hours=hours + 1))
        if m.empty:
            return pd.DataFrame(columns=COLUMNS["gold_spikes"])
        df = _score_spikes(m)
        return df[df["minute"] >= _now_minute() - timedelta(hours=hours)].reset_index(drop=True)
    return _query(
        f"""
        SELECT minute, edits, mean_prev_60, z_score, is_spike
        FROM {_table('gold_spikes')}
        WHERE minute >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL {int(hours)} HOUR)
        ORDER BY minute
        """
    )


def hourly_history(days: int = 30):
    """Edits and bot share per (date, hour) from the PySpark history job.

    Returns None if the table does not exist yet.
    """
    if demo_mode():
        return _demo_history()[0]
    if local_mode():
        return _local_history(days)[0]
    return _query(
        f"""
        SELECT date, hour, edits, bot_edits, bot_share_pct
        FROM {_table('gold_hourly_history')}
        WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL {int(days)} DAY)
        ORDER BY date, hour
        """,
        missing_ok=True,
    )


def wiki_daily(days: int = 30):
    """Edits and bot share per (date, wiki). Returns None if the table does not exist yet."""
    if demo_mode():
        return _demo_history()[1]
    if local_mode():
        return _local_history(days)[1]
    return _query(
        f"""
        SELECT date, wiki, edits, bot_share_pct
        FROM {_table('gold_wiki_daily')}
        WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL {int(days)} DAY)
        ORDER BY date, wiki
        """,
        missing_ok=True,
    )


# ---------------------------------------------------------------------------
# Pure helpers (no I/O; used by app.py and the tests)
# ---------------------------------------------------------------------------

def complete_minutes(epm: pd.DataFrame, now=None) -> pd.DataFrame:
    """Drop the current, still-filling minute (its count is always too low)."""
    if epm is None or epm.empty:
        return epm
    current = pd.Timestamp(now or datetime.now(timezone.utc)).floor("min")
    return epm[epm["minute"] < current]


def kpis(epm: pd.DataFrame, spikes_df: pd.DataFrame, now=None) -> dict:
    """Headline numbers for the KPI row.

    epm: edits_per_minute(60); spikes_df: spikes(24).
    """
    done = complete_minutes(epm, now)
    out = {"edits_last_minute": None, "edits_per_sec": None, "bot_share_pct": None, "spikes_24h": 0}
    if done is not None and not done.empty:
        out["edits_last_minute"] = int(done["edits"].iloc[-1])
        out["edits_per_sec"] = round(float(done["edits"].tail(5).mean()) / 60, 1)
        total = done["edits"].sum()
        if total:
            out["bot_share_pct"] = round(100 * float(done["bot_edits"].sum()) / float(total), 1)
    if spikes_df is not None and not spikes_df.empty:
        out["spikes_24h"] = int(spikes_df["is_spike"].fillna(False).astype(bool).sum())
    return out


def daily_rhythm(history: pd.DataFrame) -> pd.DataFrame:
    """Average edits per hour of day (UTC) across all collected days."""
    g = history.groupby("hour").agg(edits=("edits", "sum"), bot_edits=("bot_edits", "sum"),
                                    days=("date", "nunique"))
    g["avg_edits"] = (g["edits"] / g["days"]).round(0)
    g["bot_share_pct"] = (100 * g["bot_edits"] / g["edits"]).round(1)
    return g.reset_index()[["hour", "avg_edits", "bot_share_pct"]]


def with_hour_ts(history: pd.DataFrame) -> pd.DataFrame:
    """Add a UTC timestamp column `ts` built from (date, hour) for time-series charts."""
    out = history.copy()
    # str() first: BigQuery returns DATE as the db-dtypes "dbdate" type, demo data as datetime.date.
    out["date"] = out["date"].astype(str)
    out["ts"] = (pd.to_datetime(out["date"]) + pd.to_timedelta(out["hour"].astype("int64"), unit="h")).dt.tz_localize("UTC")
    return out


_SPECIAL_WIKIS = {
    "commonswiki": "commons.wikimedia.org",
    "wikidatawiki": "www.wikidata.org",
    "metawiki": "meta.wikimedia.org",
    "specieswiki": "species.wikimedia.org",
    "mediawikiwiki": "www.mediawiki.org",
}
_PROJECT_SUFFIXES = {
    "wiktionary": "wiktionary.org", "wikibooks": "wikibooks.org", "wikinews": "wikinews.org",
    "wikiquote": "wikiquote.org", "wikisource": "wikisource.org", "wikivoyage": "wikivoyage.org",
    "wikiversity": "wikiversity.org", "wiki": "wikipedia.org",
}


def page_url(wiki: str, title: str):
    """Best-effort link to a page from its wiki database name (enwiki -> en.wikipedia.org)."""
    if not wiki or not title:
        return None
    host = _SPECIAL_WIKIS.get(wiki)
    if host is None:
        for suffix, domain in _PROJECT_SUFFIXES.items():
            if wiki.endswith(suffix) and len(wiki) > len(suffix):
                lang = wiki[: -len(suffix)].replace("_", "-")
                host = f"{lang}.{domain}"
                break
    if host is None:
        return None
    return f"https://{host}/wiki/{title.replace(' ', '_')}"


# ---------------------------------------------------------------------------
# BigQuery
# ---------------------------------------------------------------------------

_client = None


def _table(name: str) -> str:
    prefix = f"{PROJECT_ID}." if PROJECT_ID else ""
    return f"`{prefix}{DATASET}.{name}`"


def _bq():
    global _client
    if _client is None:
        from google.cloud import bigquery  # lazy: not needed in demo mode

        _client = bigquery.Client(project=PROJECT_ID or None)
    return _client


def _query(sql: str, missing_ok: bool = False):
    if not missing_ok:
        return _bq().query(sql).to_dataframe()
    from google.api_core.exceptions import NotFound

    try:
        return _bq().query(sql).to_dataframe()
    except NotFound:
        return None


# ---------------------------------------------------------------------------
# Local SQLite (live data written by the processor with LOCAL_DB)
# ---------------------------------------------------------------------------

def _local_db():
    import sqlite3

    path = os.getenv("LOCAL_DB")
    if not os.path.exists(path):
        return None  # the processor has not written anything yet
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)


def _local_dedup(since: timedelta) -> str:
    """Same rule as the silver_edits_dedup view: one row per event_id (first copy), no canary."""
    cutoff = (datetime.now(timezone.utc) - since).replace(microsecond=0).isoformat()
    return f"""
        SELECT s.* FROM silver_edits s
        JOIN (SELECT event_id, MIN(rowid) AS first FROM silver_edits
              WHERE ts >= '{cutoff}' GROUP BY event_id) f ON s.rowid = f.first
        WHERE COALESCE(s.domain, '') != 'canary'
    """


def _local_read(sql: str) -> pd.DataFrame:
    db = _local_db()
    if db is None:
        return pd.DataFrame()
    try:
        return pd.read_sql_query(sql, db)
    finally:
        db.close()


def _local_minutes(since: timedelta) -> pd.DataFrame:
    df = _local_read(f"""
        SELECT substr(ts, 1, 16) AS minute, COUNT(*) AS edits,
               SUM(is_bot) AS bot_edits, SUM(1 - is_bot) AS human_edits
        FROM ({_local_dedup(since)}) GROUP BY minute ORDER BY minute""")
    if df.empty:
        return pd.DataFrame(columns=COLUMNS["gold_edits_per_minute"])
    df["minute"] = pd.to_datetime(df["minute"], utc=True)
    return df[COLUMNS["gold_edits_per_minute"]].astype({"edits": "int64", "bot_edits": "int64", "human_edits": "int64"})


def _local_top_pages() -> pd.DataFrame:
    df = _local_read(f"""
        SELECT wiki, title, COUNT(*) AS edits, SUM(is_bot) AS bot_edits, SUM(bytes_changed) AS net_bytes
        FROM ({_local_dedup(timedelta(hours=1))}) WHERE namespace = 0
        GROUP BY wiki, title ORDER BY edits DESC LIMIT 10""")
    return df if not df.empty else pd.DataFrame(columns=COLUMNS["gold_top_pages_1h"])


def _local_history(days: int):
    """Hourly and per-wiki history; in the cloud the PySpark job builds these tables."""
    rows = _local_read(f"""
        SELECT substr(ts, 1, 10) AS date, CAST(substr(ts, 12, 2) AS INTEGER) AS hour, wiki, is_bot
        FROM ({_local_dedup(timedelta(days=days))})""")
    if rows.empty:
        return None, None
    rows["date"] = pd.to_datetime(rows["date"]).dt.date
    h = rows.groupby(["date", "hour"]).agg(edits=("is_bot", "size"), bot_edits=("is_bot", "sum")).reset_index()
    h["bot_share_pct"] = (100 * h["bot_edits"] / h["edits"]).round(1)
    w = rows.groupby(["date", "wiki"]).agg(edits=("is_bot", "size"), bot=("is_bot", "sum")).reset_index()
    w["bot_share_pct"] = (100 * w["bot"] / w["edits"]).round(1)
    return h[COLUMNS["gold_hourly_history"]], w[COLUMNS["gold_wiki_daily"]]


# ---------------------------------------------------------------------------
# Demo data (seeded, so every run and screenshot looks the same shape)
# ---------------------------------------------------------------------------

def _now_minute() -> pd.Timestamp:
    return pd.Timestamp(datetime.now(timezone.utc)).floor("min")


def _rhythm(hours_utc) -> np.ndarray:
    """Daily rhythm factor: quiet around 03 UTC, busiest mid-afternoon UTC (Europe + Americas)."""
    return 1 + 0.15 * np.sin(2 * np.pi * (np.asarray(hours_utc, dtype=float) - 9) / 24)


def _demo_minutes(now=None, hours_back: int = 24) -> pd.DataFrame:
    """`hours_back` hours of complete minutes ending at the last complete minute."""
    end = pd.Timestamp(now or datetime.now(timezone.utc)).floor("min")
    minutes = pd.date_range(end=end - timedelta(minutes=1), periods=hours_back * 60, freq="min", tz="UTC")
    rng = np.random.default_rng(DEMO_SEED)
    hours = minutes.hour + minutes.minute / 60
    # Real minute counts vary more than Poisson (bursty bots), hence the extra noise factor.
    expected = DEMO_EDITS_PER_MINUTE * _rhythm(hours) * rng.normal(1, 0.07, len(minutes))
    bot_p = np.clip(DEMO_BOT_SHARE + 0.05 * np.sin(2 * np.pi * hours / 24) + rng.normal(0, 0.02, len(minutes)),
                    0.3, 0.7)
    bots = rng.poisson(expected * bot_p)
    humans = rng.poisson(expected * (1 - bot_p))
    # Spikes: a bot run (mass edits) for two minutes.
    for ago in DEMO_SPIKES_MIN_AGO:
        for k, extra in ((ago, 650), (ago - 1, 420)):
            i = len(minutes) - k
            if 0 <= i < len(minutes):
                bots[i] += extra
    df = pd.DataFrame({"minute": minutes, "bot_edits": bots.astype("int64"),
                       "human_edits": humans.astype("int64")})
    df["edits"] = df["bot_edits"] + df["human_edits"]
    return df[COLUMNS["gold_edits_per_minute"]]


def _score_spikes(epm: pd.DataFrame) -> pd.DataFrame:
    """Same logic as the gold_spikes view: z-score vs the previous 60 minutes, spike if z > 3."""
    s = epm.set_index("minute")["edits"].astype(float)
    # Window = the 60 minutes before this one (t-60 .. t-1), like
    # RANGE BETWEEN 3600 PRECEDING AND 60 PRECEDING in the SQL view.
    prev = s.shift(1, freq="min")
    mean = prev.rolling("60min", min_periods=2).mean().reindex(s.index)
    sd = prev.rolling("60min", min_periods=2).std().reindex(s.index)
    z = ((s - mean) / sd).replace([np.inf, -np.inf], np.nan)
    out = pd.DataFrame({
        "minute": s.index,
        "edits": epm["edits"].to_numpy(),
        "mean_prev_60": mean.round(1).to_numpy(),
        "z_score": z.round(2).to_numpy(),
    })
    out["is_spike"] = (out["z_score"] > 3).fillna(False).astype(bool)
    return out[COLUMNS["gold_spikes"]]


_DEMO_PAGES = [
    ("enwiki", "2026 FIFA World Cup qualification"),
    ("wikidatawiki", "Q125432781"),
    ("enwiki", "Deaths in November 2026"),
    ("commonswiki", "Category:Uploaded with UploadWizard"),
    ("dewiki", "Liste der Biografien/Mül"),
    ("enwiki", "List of highest-grossing films"),
    ("frwiki", "Élections municipales françaises de 2026"),
    ("eswiki", "Copa Libertadores 2026"),
    ("jawiki", "紅白歌合戦"),
    ("enwiki", "Wikipedia"),
    ("itwiki", "Serie A 2026-2027"),
    ("ruwiki", "Санкт-Петербург"),
]


def _demo_top_pages() -> pd.DataFrame:
    rng = np.random.default_rng(DEMO_SEED + 1)
    pages = _DEMO_PAGES[:10]
    edits = np.sort(rng.integers(12, 95, len(pages)))[::-1]
    bot_frac = rng.uniform(0, 0.9, len(pages))
    df = pd.DataFrame({
        "wiki": [w for w, _ in pages],
        "title": [t for _, t in pages],
        "edits": edits.astype("int64"),
        "bot_edits": np.round(edits * bot_frac).astype("int64"),
        "net_bytes": rng.integers(-4000, 25000, len(pages)).astype("int64"),
    })
    return df[COLUMNS["gold_top_pages_1h"]]


_DEMO_WIKIS = {  # share of all edits, bot share %
    "wikidatawiki": (0.38, 78.0),
    "commonswiki": (0.17, 55.0),
    "enwiki": (0.15, 22.0),
    "dewiki": (0.05, 18.0),
    "frwiki": (0.04, 20.0),
    "eswiki": (0.03, 15.0),
    "ruwiki": (0.03, 25.0),
    "jawiki": (0.02, 12.0),
    "itwiki": (0.02, 20.0),
    "zhwiki": (0.02, 15.0),
    "ptwiki": (0.02, 18.0),
}


def _demo_history(now=None):
    """(hourly_history, wiki_daily) for the last DEMO_HISTORY_DAYS full days plus today so far."""
    rng = np.random.default_rng(DEMO_SEED + 2)
    end = pd.Timestamp(now or datetime.now(timezone.utc)).floor("h")
    hours = pd.date_range(end=end - timedelta(hours=1),
                          start=end.floor("D") - timedelta(days=DEMO_HISTORY_DAYS), freq="h", tz="UTC")
    weekend = np.isin(hours.day_of_week, [5, 6])
    expected = 60 * DEMO_EDITS_PER_MINUTE * _rhythm(hours.hour) * np.where(weekend, 0.92, 1.0)
    edits = rng.poisson(expected)
    bot_p = np.clip(DEMO_BOT_SHARE + 0.05 * np.sin(2 * np.pi * hours.hour / 24) + rng.normal(0, 0.015, len(hours)),
                    0.3, 0.7)
    bots = np.round(edits * bot_p).astype("int64")
    hourly = pd.DataFrame({
        "date": hours.date,
        "hour": hours.hour.astype("int64"),
        "edits": edits.astype("int64"),
        "bot_edits": bots,
    })
    hourly["bot_share_pct"] = (100 * hourly["bot_edits"] / hourly["edits"]).round(1)

    per_day = hourly.groupby("date")["edits"].sum()
    rows = []
    for date, total in per_day.items():
        for wiki, (share, bot_pct) in _DEMO_WIKIS.items():
            rows.append({
                "date": date,
                "wiki": wiki,
                "edits": int(total * share * rng.uniform(0.9, 1.1)),
                "bot_share_pct": round(float(np.clip(bot_pct + rng.normal(0, 3), 0, 100)), 1),
            })
    daily = pd.DataFrame(rows)
    return hourly[COLUMNS["gold_hourly_history"]], daily[COLUMNS["gold_wiki_daily"]]
