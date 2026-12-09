"""Draw the Wikipedia Live Pulse architecture diagram (PNG + SVG).

Only needs matplotlib (no graphviz, no `diagrams` package):

    pip install matplotlib
    python docs/architecture/make_diagram.py

Writes architecture.png (1600 x 1000 px, white background) and architecture.svg
next to this script. All positions are in a 160 x 100 coordinate grid, so moving a
box means changing two numbers.
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")  # no window needed
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

OUT_DIR = Path(__file__).resolve().parent
W, H = 160, 100            # coordinate grid
FIG_W, FIG_H, DPI = 16, 10, 100   # -> 1600 x 1000 px

# One colour per group: (group fill, group border / title, box fill)
C = {
    "source":  ("#F3F4F6", "#4B5563", "#FFFFFF"),
    "ingest":  ("#EAF2FD", "#1A5FB4", "#FFFFFF"),
    "process": ("#FFF4E5", "#B45309", "#FFFFFF"),
    "storage": ("#EAF7EE", "#1E7B3C", "#FFFFFF"),
    "serving": ("#F3EDFB", "#6D3FB0", "#FFFFFF"),
    "ops":     ("#F7F7F7", "#555555", "#FFFFFF"),
}
TEXT = "#1F2937"
MUTED = "#4B5563"
ARROW = "#374151"
FAIL = "#B91C1C"


def group(ax, x, y, w, h, title, key):
    fill, edge, _ = C[key]
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=1.6",
                                fc=fill, ec=edge, lw=1.6, zorder=1))
    ax.text(x + w / 2, y + h - 2.3, title, ha="center", va="center",
            fontsize=13, fontweight="bold", color=edge, zorder=2)


def box(ax, x, y, w, h, title, body, key, title_size=11.5, body_size=9.2):
    """Box with a bold title line and smaller body lines; (x, y) = lower-left corner."""
    _, edge, fill = C[key]
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0,rounding_size=1.0",
                                fc=fill, ec=edge, lw=1.3, zorder=3))
    ax.text(x + w / 2, y + h - 2.2, title, ha="center", va="center",
            fontsize=title_size, fontweight="bold", color=TEXT, zorder=4)
    if body:
        ax.text(x + w / 2, y + h - 4.3, body, ha="center", va="top",
                fontsize=body_size, color=MUTED, linespacing=1.35, zorder=4)


def arrow(ax, p, q, label=None, color=ARROW, style="-", lw=1.8, label_xy=None,
          label_color=None, rad=0.0, ha="center", label_size=8.8):
    ax.add_patch(FancyArrowPatch(p, q, arrowstyle="-|>", mutation_scale=15,
                                 lw=lw, color=color, linestyle=style,
                                 connectionstyle=f"arc3,rad={rad}",
                                 shrinkA=0, shrinkB=0, zorder=5))
    if label:
        lx, ly = label_xy if label_xy else ((p[0] + q[0]) / 2, (p[1] + q[1]) / 2 + 1.4)
        ax.text(lx, ly, label, ha=ha, va="center", fontsize=label_size,
                color=label_color or color, zorder=6,
                bbox=dict(boxstyle="round,pad=0.18", fc="white", ec="none", alpha=0.9))


def main():
    fig = plt.figure(figsize=(FIG_W, FIG_H), dpi=DPI, facecolor="white")
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(0, W)
    ax.set_ylim(0, H)
    ax.axis("off")

    # ------------------------------------------------------------ title + legend
    ax.text(3, 96.2, "Wikipedia Live Pulse: architecture", fontsize=20,
            fontweight="bold", color=TEXT, va="center")
    ax.text(3, 92.4, "Kappa streaming pipeline on Google Cloud (region europe-west3), "
            "BigQuery medallion layers, one service account per component",
            fontsize=11, color=MUTED, va="center")
    lx, ly = 118, 96.0
    for i, (lab, col, sty) in enumerate([("data flow", ARROW, "-"),
                                         ("failure path (nack, dead letter)", FAIL, "--"),
                                         ("batch / build path", ARROW, ":")]):
        yy = ly - i * 2.4
        ax.add_patch(FancyArrowPatch((lx, yy), (lx + 6, yy), arrowstyle="-|>",
                                     mutation_scale=12, lw=1.6, color=col, linestyle=sty))
        ax.text(lx + 7, yy, lab, fontsize=9.5, color=MUTED, va="center")

    # ------------------------------------------------------------ groups
    top, bot = 87, 30
    group(ax, 2, bot, 21, top - bot, "Source", "source")
    group(ax, 26, bot, 33, top - bot, "Ingestion", "ingest")
    group(ax, 62, bot, 31, top - bot, "Processing / Batch", "process")
    group(ax, 96, bot, 38, top - bot, "Storage (medallion)", "storage")
    group(ax, 137, bot, 21, top - bot, "Serving", "serving")
    group(ax, 2, 3, 156, 20, "CI/CD & Ops", "ops")

    # ------------------------------------------------------------ source
    box(ax, 4, 66, 17, 15, "Wikimedia\nEventStreams",
        "", "source")
    ax.text(12.5, 75.0, "SSE, stream\nrecentchange\n~15 edits/s", ha="center", va="top",
            fontsize=9.2, color=MUTED, linespacing=1.35, zorder=4)

    # ------------------------------------------------------------ ingestion
    box(ax, 29, 67, 27, 14, "producer",
        "Cloud Run service, always-on\nmin = max = 1, no CPU throttling\n"
        "edits only, canary filtered", "ingest")
    box(ax, 29, 48, 27, 13.5, "Pub/Sub topic wiki-edits",
        "7-day retention, seek / replay\nsubscription wiki-edits-processor\n"
        "at-least-once, ack deadline 60 s", "ingest", title_size=11)
    box(ax, 29, 33, 27, 10, "Dead-letter topic",
        "wiki-edits-dlq (+ inspect sub)\nafter 15 delivery attempts", "ingest",
        title_size=10.5, body_size=8.8)

    # ------------------------------------------------------------ processing / batch
    box(ax, 65, 48, 25, 33, "processor",
        "Cloud Run service, always-on\nmin = max = 1, no CPU throttling\n\n"
        "StreamingPull subscriber\nbatches of 500 rows or 2 s\n\n"
        "writes bronze + silver rows\nack after write, nack per\nfailed row only\n\n"
        "stateless: aggregation and\nspike detection run in SQL", "process")
    box(ax, 65, 33, 25, 11, "history job (PySpark)",
        "Dataproc Serverless, on demand\n30 days, dedup by event_id", "process",
        title_size=10.5, body_size=8.8)

    # ------------------------------------------------------------ storage
    ax.text(115, 81.6, "BigQuery dataset  wiki", ha="center", va="center",
            fontsize=10, color=C["storage"][1], style="italic")
    box(ax, 99, 70, 32, 9.5, "Bronze: bronze_events",
        "raw JSON, partition by day, 30-day expiry", "storage",
        title_size=10.5, body_size=8.8)
    box(ax, 99, 58, 32, 9.5, "Silver: silver_edits",
        "typed rows, partition DATE(ts), cluster wiki, is_bot", "storage",
        title_size=10.5, body_size=8.6)
    box(ax, 99, 44.5, 32, 11, "Gold views (SQL)",
        "silver_edits_dedup, edits/min, bot share,\ntop pages 1 h, z-score spikes",
        "storage", title_size=10.5, body_size=8.6)
    box(ax, 99, 32.5, 32, 9.5, "Gold batch tables",
        "gold_hourly_history, gold_wiki_daily", "storage",
        title_size=10.5, body_size=8.6)

    # ------------------------------------------------------------ serving
    box(ax, 140, 67, 15, 10, "Users",
        "browser, HTTPS\npublic URL", "serving", body_size=8.8)
    box(ax, 140, 42, 15, 14, "dashboard",
        "Streamlit on\nCloud Run\nscale to zero\n(min 0, max 2)", "serving",
        body_size=8.8)

    # ------------------------------------------------------------ main data flow
    arrow(ax, (21, 74), (29, 74), "SSE", label_xy=(25, 76))
    arrow(ax, (42.5, 67), (42.5, 62), "publish JSON", label_xy=(48.5, 64.5))
    arrow(ax, (56, 57), (65, 57), "pull", label_xy=(60.5, 59))
    arrow(ax, (65, 52), (56, 52), "ack / nack", color=FAIL, style="--",
          label_xy=(60.5, 50))
    arrow(ax, (42.5, 48), (42.5, 43), "nacked 15x", color=FAIL, style="--",
          label_xy=(49.2, 45))
    arrow(ax, (90, 74.5), (99, 74.5))
    arrow(ax, (90, 62.5), (99, 62.5))
    ax.text(94.5, 68.6, "insertAll\n+ insertId", ha="center", va="center", fontsize=8.6,
            color=ARROW, linespacing=1.2, zorder=6,
            bbox=dict(boxstyle="round,pad=0.25", fc="white", ec="#9CA3AF", lw=0.8))
    arrow(ax, (115, 58), (115, 55.5))
    arrow(ax, (131, 50), (140, 50), "query", label_xy=(135.5, 52))
    arrow(ax, (131, 37), (140, 44.5), style=":")
    arrow(ax, (147.5, 56), (147.5, 67), "view", label_xy=(151.5, 61.5))

    # batch path: silver -> Dataproc -> gold batch tables
    arrow(ax, (99, 60), (90, 42), "read", style=":", label_xy=(95.6, 51.4), rad=0.0)
    arrow(ax, (90, 37), (99, 37), "write", style=":", label_xy=(94.5, 39))

    # ------------------------------------------------------------ CI/CD & Ops
    oy, oh = 5.5, 11.0
    box(ax, 5, oy, 26, oh, "GitHub",
        "repo + Actions CI\npytest on push / PR", "ops")
    box(ax, 36, oy, 26, oh, "Cloud Build",
        "builds the 3 Docker images\n(deploy.sh, no local Docker)", "ops")
    box(ax, 67, oy, 26, oh, "Artifact Registry",
        "Docker repo wiki, europe-west3\nimages run on the 3 Cloud Run\nservices (gcloud run deploy)", "ops")
    box(ax, 98, oy, 26, oh, "IAM",
        "service account per component\nleast privilege roles", "ops")
    box(ax, 129, oy, 26, oh, "Ops",
        "setup.sh / deploy.sh / teardown.sh\n/health endpoints, Cloud Logging",
        "ops", body_size=8.6)
    arrow(ax, (31, oy + oh / 2), (36, oy + oh / 2), style=":")
    arrow(ax, (62, oy + oh / 2), (67, oy + oh / 2), style=":")

    fig.savefig(OUT_DIR / "architecture.png", dpi=DPI, facecolor="white")
    fig.savefig(OUT_DIR / "architecture.svg", facecolor="white")
    print("wrote", OUT_DIR / "architecture.png", "and architecture.svg")


if __name__ == "__main__":
    main()
