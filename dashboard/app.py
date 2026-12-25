"""Wikipedia Live Pulse: Streamlit dashboard on top of the BigQuery gold layer.

Run locally without GCP:   DEMO_MODE=1 streamlit run app.py
Against BigQuery:          PROJECT_ID=<id> streamlit run app.py   (needs gcloud ADC credentials)
"""
from datetime import datetime, timezone

import altair as alt
import pandas as pd
import streamlit as st

import data

REFRESH_SECONDS = 60
BOT_COLOR, HUMAN_COLOR, SPIKE_COLOR = "#7c6fd6", "#2a9d8f", "#e4572e"

st.set_page_config(page_title="Wikipedia Live Pulse", page_icon=":bar_chart:", layout="wide")


# ---------------------------------------------------------------------------
# Cached queries (BigQuery views are re-read at most once per TTL per server)
# ---------------------------------------------------------------------------

@st.cache_data(ttl=REFRESH_SECONDS, show_spinner=False)
def load_live():
    return {
        "epm": data.edits_per_minute(60),
        "spikes": data.spikes(24),
        "hourly": data.bot_share_hourly(),
        "top": data.top_pages_1h(),
        "loaded_at": datetime.now(timezone.utc),
    }


class _HistoryMissing(Exception):
    """Raised inside the cached loader so that "no history yet" is NOT cached."""


@st.cache_data(ttl=10 * 60, show_spinner=False)
def _load_history_cached():
    hourly = data.hourly_history(30)
    if hourly is None or hourly.empty:
        # st.cache_data does not cache exceptions, so the next page load asks
        # BigQuery again and the charts appear as soon as the batch job has run.
        raise _HistoryMissing()
    return {"hourly": hourly, "wikis": data.wiki_daily(30)}


def load_history():
    try:
        return _load_history_cached()
    except _HistoryMissing:
        return {"hourly": None, "wikis": None}


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

# Axis formats: 24-hour clock (Altair's default is 12-hour, e.g. "03 PM", "03:25"),
# and percentages with one decimal instead of raw floats like "32.700000".
MINUTE_FMT = "%H:%M"
HOUR_FMT = "%H:00"
DAY_HOUR_FMT = "%d %b %H:00"
PCT_FMT = ".1f"


def minute_chart(epm: pd.DataFrame, spikes: pd.DataFrame) -> alt.Chart:
    long = epm.melt(id_vars="minute", value_vars=["bot_edits", "human_edits"],
                    var_name="who", value_name="count")
    long["who"] = long["who"].map({"bot_edits": "Bots", "human_edits": "Humans"})
    lines = alt.Chart(long).mark_line(point=False, strokeWidth=2).encode(
        x=alt.X("minute:T", title="Minute (UTC)", axis=alt.Axis(format=MINUTE_FMT)),
        y=alt.Y("count:Q", title="Edits per minute"),
        color=alt.Color("who:N", title=None,
                        scale=alt.Scale(domain=["Bots", "Humans"], range=[BOT_COLOR, HUMAN_COLOR]),
                        legend=alt.Legend(orient="top")),
        tooltip=[alt.Tooltip("minute:T", format="%H:%M"), "who:N", "count:Q"],
    )
    is_spike = spikes["is_spike"].fillna(False).astype(bool)
    window = spikes[is_spike & (spikes["minute"] >= epm["minute"].min())]
    if window.empty:
        return lines.properties(height=320)
    rules = alt.Chart(window).mark_rule(color=SPIKE_COLOR, strokeDash=[4, 3], strokeWidth=2).encode(
        x="minute:T",
        tooltip=[alt.Tooltip("minute:T", title="Spike at", format="%H:%M"),
                 alt.Tooltip("edits:Q", title="Edits"),
                 alt.Tooltip("mean_prev_60:Q", title="Normal (prev. 60 min)"),
                 alt.Tooltip("z_score:Q", title="z-score")],
    )
    return (rules + lines).properties(height=320)


def share_donut(bot: int, human: int) -> alt.Chart:
    df = pd.DataFrame({"who": ["Bots", "Humans"], "edits": [bot, human]})
    return alt.Chart(df).mark_arc(innerRadius=60).encode(
        theta="edits:Q",
        color=alt.Color("who:N", title=None,
                        scale=alt.Scale(domain=["Bots", "Humans"], range=[BOT_COLOR, HUMAN_COLOR]),
                        legend=alt.Legend(orient="bottom")),
        tooltip=["who:N", "edits:Q"],
    ).properties(height=260)


def bot_share_line(df: pd.DataFrame, x: str, x_title: str, x_format: str,
                   points: bool = True) -> alt.Chart:
    return alt.Chart(df).mark_line(color=BOT_COLOR, point=points).encode(
        x=alt.X(x, title=x_title, axis=alt.Axis(format=x_format)),
        y=alt.Y("bot_share_pct:Q", title="Bot share (%)", scale=alt.Scale(zero=False),
                axis=alt.Axis(format=PCT_FMT)),
        tooltip=[alt.Tooltip(x, title=x_title, format=x_format),
                 alt.Tooltip("bot_share_pct:Q", title="Bot share (%)", format=PCT_FMT)],
    ).properties(height=260)


# ---------------------------------------------------------------------------
# Tabs
# ---------------------------------------------------------------------------

def render_live():
    try:
        live = load_live()
    except Exception as exc:  # BigQuery unreachable, missing credentials, ...
        st.error(f"Could not load live data from {data.source_label()}: {exc}")
        return
    epm, spikes, hourly, top = live["epm"], live["spikes"], live["hourly"], live["top"]
    if epm is None or epm.empty:
        st.info("No edits in the last 60 minutes yet. Are the producer and processor running?")
        return

    epm = data.complete_minutes(epm)
    k = data.kpis(epm, spikes)
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Edits in last minute", f"{k['edits_last_minute']:,}" if k["edits_last_minute"] is not None else "–")
    c2.metric("Edits / sec (5-min avg)", k["edits_per_sec"] if k["edits_per_sec"] is not None else "–")
    c3.metric("Bot share, last hour", f"{k['bot_share_pct']} %" if k["bot_share_pct"] is not None else "–")
    c4.metric("Spikes in last 24 h", k["spikes_24h"], help="Minutes with z-score > 3 vs the previous 60 minutes")

    st.subheader("Edits per minute, last 60 minutes")
    st.altair_chart(minute_chart(epm, spikes), width="stretch")
    st.caption("Dashed red lines mark spike minutes (z-score > 3 vs the previous 60 minutes).")

    left, right = st.columns([1, 2])
    with left:
        st.subheader("Bots vs humans, last hour")
        st.altair_chart(share_donut(int(epm["bot_edits"].sum()), int(epm["human_edits"].sum())),
                        width="stretch")
    with right:
        st.subheader("Bot share per hour, last 24 h")
        if hourly is not None and not hourly.empty:
            st.altair_chart(bot_share_line(hourly, "hour:T", "Hour (UTC)", HOUR_FMT), width="stretch")

    st.subheader("Top 10 pages, last hour")
    if top is None or top.empty:
        st.info("No article edits in the last hour.")
    else:
        top = top.copy()
        top["link"] = [data.page_url(w, t) for w, t in zip(top["wiki"], top["title"])]
        st.dataframe(
            top[["wiki", "title", "edits", "bot_edits", "net_bytes", "link"]],
            hide_index=True,
            width="stretch",
            column_config={
                "wiki": st.column_config.TextColumn("Wiki"),
                "title": st.column_config.TextColumn("Page"),
                "edits": st.column_config.NumberColumn("Edits"),
                "bot_edits": st.column_config.NumberColumn("Bot edits"),
                "net_bytes": st.column_config.NumberColumn("Net bytes", help="Sum of size changes"),
                "link": st.column_config.LinkColumn("Open", display_text="open"),
            },
        )
    st.caption(f"Data loaded {live['loaded_at']:%H:%M:%S} UTC from {data.source_label()}. "
               f"Refreshes every {REFRESH_SECONDS} s.")


def render_history():
    try:
        hist = load_history()
    except Exception as exc:
        st.error(f"Could not load history from {data.source_label()}: {exc}")
        return
    hourly, wikis = hist["hourly"], hist["wikis"]
    if hourly is None or hourly.empty:
        st.info("History is not available yet. The batch job writes `gold_hourly_history` "
                "and `gold_wiki_daily`; once it has run, the charts appear here.")
        return

    h = data.with_hour_ts(hourly)
    days = h["date"].nunique()
    c1, c2, c3 = st.columns(3)
    c1.metric("Days collected", days)
    c2.metric("Edits in history", f"{int(h['edits'].sum()):,}")
    c3.metric("Overall bot share", f"{100 * h['bot_edits'].sum() / h['edits'].sum():.1f} %")

    st.subheader("Edits per hour")
    st.altair_chart(alt.Chart(h).mark_area(color=HUMAN_COLOR, opacity=0.6, line=True).encode(
        x=alt.X("ts:T", title="Hour (UTC)", axis=alt.Axis(format=DAY_HOUR_FMT)),
        y=alt.Y("edits:Q", title="Edits per hour"),
        tooltip=[alt.Tooltip("ts:T", format="%Y-%m-%d %H:00"), "edits:Q",
                 alt.Tooltip("bot_share_pct:Q", title="Bot share (%)", format=PCT_FMT)],
    ).properties(height=280), width="stretch")

    st.subheader("Bot share per hour")
    st.altair_chart(bot_share_line(h, "ts:T", "Hour (UTC)", DAY_HOUR_FMT, points=False),
                    width="stretch")

    left, right = st.columns(2)
    with left:
        st.subheader("Daily rhythm (UTC)")
        rhythm = data.daily_rhythm(hourly)
        st.altair_chart(alt.Chart(rhythm).mark_bar(color=HUMAN_COLOR).encode(
            x=alt.X("hour:O", title="Hour of day (UTC)"),
            y=alt.Y("avg_edits:Q", title="Avg edits per hour"),
            tooltip=["hour:O", alt.Tooltip("avg_edits:Q", format=",.0f"),
                     alt.Tooltip("bot_share_pct:Q", title="Bot share (%)", format=PCT_FMT)],
        ).properties(height=280), width="stretch")
    with right:
        st.subheader("Top wikis by edits")
        if wikis is None or wikis.empty:
            st.info("`gold_wiki_daily` is not available yet.")
        else:
            top = (wikis.assign(bot_edits=wikis["edits"] * wikis["bot_share_pct"] / 100)
                   .groupby("wiki", as_index=False)[["edits", "bot_edits"]].sum())
            top["bot_share_pct"] = (100 * top["bot_edits"] / top["edits"]).round(1)
            top = top.nlargest(10, "edits")
            st.altair_chart(alt.Chart(top).mark_bar(color=BOT_COLOR).encode(
                x=alt.X("edits:Q", title="Edits"),
                y=alt.Y("wiki:N", sort="-x", title=None),
                tooltip=["wiki:N", "edits:Q", alt.Tooltip("bot_share_pct:Q", title="Bot share %")],
            ).properties(height=280), width="stretch")
    st.caption(f"{days} days from {h['date'].min()} to {h['date'].max()}, source {data.source_label()}.")


# ---------------------------------------------------------------------------
# Page
# ---------------------------------------------------------------------------

st.title("Wikipedia Live Pulse")
head_l, head_r = st.columns([4, 1])
head_l.caption("Real-time analytics of Wikipedia edits: EventStreams -> Pub/Sub -> BigQuery gold layer.")
if head_r.button("Refresh now", width="stretch"):
    st.cache_data.clear()
    st.rerun()
if data.demo_mode():
    st.warning("Demo mode: showing generated sample data, not live BigQuery data.")
elif data.local_mode():
    st.info("Local mode: real live Wikipedia edits, processed on this computer with the same producer and "
            "processor code (Pub/Sub emulator, and a local SQLite file instead of BigQuery).")

live_tab, history_tab = st.tabs(["Live", "History"])

# st.fragment(run_every=...) re-runs only the Live section every minute, built into Streamlit >= 1.37.
_fragment = getattr(st, "fragment", None)
live_section = _fragment(run_every=REFRESH_SECONDS)(render_live) if _fragment else render_live

with live_tab:
    live_section()
with history_tab:
    render_history()
