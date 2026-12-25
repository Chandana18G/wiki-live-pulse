"""Wikipedia Live Pulse - processor.

Pulls edit events from the Pub/Sub subscription, turns each into a bronze row
(raw event) and a silver row (typed, cleaned), and writes them to BigQuery in
small batches. Messages are acknowledged only AFTER BigQuery accepted the
batch, so a crash never loses data (at-least-once). Duplicates are handled by
BigQuery insert ids (event id) and by the dedup view in sql/02_gold_views.sql.

The processor keeps no state, so several instances can run side by side;
spike detection happens in SQL (gold layer) on top of silver.

Modes
- normal:          read Pub/Sub, write BigQuery
- SOURCE_FILE=...  read a .jsonl file instead of Pub/Sub (testing)
- DRY_RUN=1        print rows instead of writing BigQuery
"""
import json
import logging
import os
import signal
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from transform import now_iso, to_bronze, to_iso_utc, to_silver

sys.stdout.reconfigure(encoding="utf-8", errors="replace")
sys.stderr.reconfigure(encoding="utf-8", errors="replace")

PROJECT_ID = os.getenv("PROJECT_ID", "")
SUBSCRIPTION_ID = os.getenv("SUBSCRIPTION_ID", "wiki-edits-processor")
TOPIC_ID = os.getenv("TOPIC_ID", "wiki-edits")
# Local Docker Compose only: create the subscription on the Pub/Sub emulator.
# On GCP, infra/setup.sh creates it (with the dead-letter policy).
CREATE_SUBSCRIPTION = os.getenv("CREATE_SUBSCRIPTION", "0") == "1"
DATASET = os.getenv("BQ_DATASET", "wiki")
BRONZE_TABLE = os.getenv("BQ_BRONZE_TABLE", "bronze_events")
SILVER_TABLE = os.getenv("BQ_SILVER_TABLE", "silver_edits")
DRY_RUN = os.getenv("DRY_RUN", "0") == "1"
LOCAL_DB = os.getenv("LOCAL_DB", "")   # local demo: write to this SQLite file instead of BigQuery
SOURCE_FILE = os.getenv("SOURCE_FILE", "")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "500"))
FLUSH_SECONDS = float(os.getenv("FLUSH_SECONDS", "2"))
PORT = int(os.getenv("PORT", "8080"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("processor")

stats = {"written": 0, "skipped": 0, "failed_batches": 0, "failed_rows": 0, "started": time.time()}
stop_event = threading.Event()


# ---------------------------------------------------------------- health check
class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps({"status": "ok", **stats}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def start_health_server():
    server = HTTPServer(("0.0.0.0", PORT), HealthHandler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    log.info("Health endpoint on port %d", PORT)


# ---------------------------------------------------------------- sinks (SQLite, BigQuery)
class LocalSink:
    """Local demo sink: the same bronze and silver rows, stored in one SQLite file.

    Used when Google Cloud is not available. It keeps the at-least-once design:
    rows are only appended here; the dashboard removes duplicates by event_id,
    like the silver_edits_dedup view in BigQuery.
    """

    SILVER_COLS = ["event_id", "ts", "wiki", "domain", "title", "namespace", "is_bot", "is_minor",
                   "length_old", "length_new", "bytes_changed", "revision_new", "publish_ts", "ingest_ts"]

    def __init__(self, path):
        import sqlite3

        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")   # the dashboard can read while we write
        self.db.execute("CREATE TABLE IF NOT EXISTS bronze_events (event_id TEXT, ingest_ts TEXT, payload TEXT)")
        self.db.execute(f"CREATE TABLE IF NOT EXISTS silver_edits ({', '.join(self.SILVER_COLS)})")
        self.db.execute("CREATE INDEX IF NOT EXISTS silver_ts ON silver_edits (ts)")
        self.db.commit()
        self.lock = threading.Lock()
        log.info("LOCAL_DB: writing bronze and silver rows to %s", path)

    def write(self, bronze_rows, silver_rows, silver_pos) -> set:
        try:
            with self.lock, self.db:  # one transaction per batch, one writer at a time
                self.db.executemany("INSERT INTO bronze_events VALUES (?, ?, ?)",
                                    [(r["event_id"], r["ingest_ts"], r["payload"]) for r in bronze_rows])
                self.db.executemany(
                    f"INSERT INTO silver_edits VALUES ({', '.join('?' * len(self.SILVER_COLS))})",
                    [tuple(r.get(c) for c in self.SILVER_COLS) for r in silver_rows])
        except Exception as exc:  # noqa: BLE001 - nack the whole batch, Pub/Sub redelivers
            log.error("Local write failed: %s", exc)
            return set(range(len(bronze_rows)))
        for row in silver_rows[:2]:  # a short live sample in the log, for the demo
            log.info("saved [%s] bot=%s %s", row["wiki"], row["is_bot"], row["title"])
        return set()


class Sink:
    def __init__(self):
        if DRY_RUN:
            self.client = None
            log.info("DRY_RUN: rows are printed, not written")
            return
        if not PROJECT_ID:
            raise SystemExit("PROJECT_ID is required (or set DRY_RUN=1)")
        from google.cloud import bigquery

        self.client = bigquery.Client(project=PROJECT_ID)
        self.bronze = f"{PROJECT_ID}.{DATASET}.{BRONZE_TABLE}"
        self.silver = f"{PROJECT_ID}.{DATASET}.{SILVER_TABLE}"
        log.info("Writing to %s and %s", self.bronze, self.silver)

    def write(self, bronze_rows, silver_rows, silver_pos) -> set:
        """Write one batch. Returns the positions (in bronze_rows) of the events that
        failed; an empty set means everything was stored.

        silver_pos[i] is the bronze position of silver_rows[i]. skip_invalid_rows=True
        makes BigQuery store the valid rows and report only the bad ones, so one bad
        row does not fail the whole batch (and healthy messages are not retried).
        """
        if self.client is None:
            for row in silver_rows:
                print(f"[{row['wiki']}] bot={row['is_bot']} {row['bytes_changed']:+} {row['title']}"
                      if row["bytes_changed"] is not None else f"[{row['wiki']}] {row['title']}")
            return set()
        failed = set()
        try:
            # row_ids = event id: BigQuery drops a repeat of the same id (best effort, ~1 min)
            errors = self.client.insert_rows_json(
                self.bronze, bronze_rows, row_ids=[r["event_id"] for r in bronze_rows],
                skip_invalid_rows=True)
            failed |= {e["index"] for e in errors}
            if silver_rows:
                errors_s = self.client.insert_rows_json(
                    self.silver, silver_rows, row_ids=[r["event_id"] for r in silver_rows],
                    skip_invalid_rows=True)
                failed |= {silver_pos[e["index"]] for e in errors_s}
                errors = errors + errors_s
        except Exception as exc:  # noqa: BLE001 - whole request failed (outage, auth, ...)
            log.error("BigQuery insert failed: %s", exc)
            return set(range(len(bronze_rows)))
        if errors:
            log.error("BigQuery rejected %d rows (first 3): %s", len(failed), errors[:3])
        return failed


# ---------------------------------------------------------------- batching
class Batcher:
    """Collects rows; flushes every FLUSH_SECONDS or BATCH_SIZE rows.

    Each message is acked only after BigQuery stored its rows, and nacked if they
    failed (Pub/Sub then redelivers it; after max delivery attempts it goes to the
    dead-letter topic). Acks are per message, so one bad row never holds back the rest.
    """

    def __init__(self, sink: Sink):
        self.sink = sink
        self.lock = threading.Lock()
        self.items = []  # (bronze_row, silver_row or None, message or None)

    def add(self, bronze_row, silver_row, message=None):
        with self.lock:
            self.items.append((bronze_row, silver_row, message))
            full = len(self.items) >= BATCH_SIZE
        if full:
            self.flush()

    def flush(self):
        with self.lock:
            items, self.items = self.items, []
        if not items:
            return
        bronze = [b for b, _, _ in items]
        silver_pos = [i for i, (_, s, _) in enumerate(items) if s is not None]
        silver = [items[i][1] for i in silver_pos]
        failed = self.sink.write(bronze, silver, silver_pos)
        for i, (_, s, m) in enumerate(items):
            if m is not None:
                m.nack() if i in failed else m.ack()  # nack = Pub/Sub redelivers later
        stats["written"] += sum(1 for i in silver_pos if i not in failed)
        if failed:
            stats["failed_batches"] += 1
            stats["failed_rows"] += len(failed)

    def run_timer(self):
        while not stop_event.wait(FLUSH_SECONDS):
            self.flush()


def handle(raw: bytes, batcher: Batcher, message=None):
    try:
        event = json.loads(raw)
    except json.JSONDecodeError:
        stats["skipped"] += 1
        log.warning("Dropped a malformed message")
        if message is not None:
            message.ack()  # a broken message will never parse; don't redeliver forever
        return
    ingest = now_iso()
    publish = to_iso_utc(getattr(message, "publish_time", None)) if message is not None else None
    silver = to_silver(event, ingest, publish)
    if silver is None:
        stats["skipped"] += 1
    batcher.add(to_bronze(event, ingest), silver, message)


# ---------------------------------------------------------------- sources
def run_from_file(batcher: Batcher):
    with open(SOURCE_FILE, encoding="utf-8") as f:
        for line in f:
            if line.strip():
                handle(line.encode("utf-8"), batcher)
    batcher.flush()
    log.info("File done: %d silver rows, %d skipped", stats["written"], stats["skipped"])


def ensure_subscription(subscriber, sub_path, attempts=30, wait=2.0):
    """Create the subscription if it is missing (local emulator only).
    Waits for the producer to create the topic first."""
    from google.api_core.exceptions import AlreadyExists, NotFound

    topic_path = f"projects/{PROJECT_ID}/topics/{TOPIC_ID}"
    for _ in range(attempts):
        try:
            subscriber.create_subscription(name=sub_path, topic=topic_path)
            log.info("Created subscription %s", sub_path)
            return
        except AlreadyExists:
            return
        except NotFound:  # topic not there yet
            time.sleep(wait)
    raise SystemExit(f"Topic {topic_path} not found; is the producer running?")


def run_from_pubsub(batcher: Batcher):
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)
    if CREATE_SUBSCRIPTION:
        ensure_subscription(subscriber, sub_path)
    flow = pubsub_v1.types.FlowControl(max_messages=2 * BATCH_SIZE)
    future = subscriber.subscribe(sub_path, callback=lambda m: handle(m.data, batcher, m), flow_control=flow)
    log.info("Listening on %s", sub_path)
    threading.Thread(target=batcher.run_timer, daemon=True).start()
    while not stop_event.wait(30):
        log.info("silver rows written: %d (skipped %d, failed batches %d)",
                 stats["written"], stats["skipped"], stats["failed_batches"])
    # Flush (write + ack) while the subscriber can still send acks, then stop
    # pulling. Messages that arrive after this flush stay unacked and are simply
    # redelivered later (a duplicate at worst, never a loss). Cloud Run allows
    # only 10 s after SIGTERM, so keep the wait short.
    batcher.flush()
    future.cancel()
    try:
        future.result(timeout=5)
    except Exception:  # noqa: BLE001 - cancelled futures raise; that's expected
        pass


def _handle_signal(signum, _frame):
    log.info("Signal %s received, shutting down", signum)
    stop_event.set()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)
    batcher = Batcher(LocalSink(LOCAL_DB) if LOCAL_DB else Sink())
    if SOURCE_FILE:
        run_from_file(batcher)
    else:
        start_health_server()
        run_from_pubsub(batcher)
