"""Static checks for the SQL files (no BigQuery needed).

- the data quality and evaluation files exist
- every check in 05_data_quality.sql returns check_name, failed_rows, total_rows, passed
- every query that reads silver_edits / silver_edits_dedup filters on ts (partition
  pruning, keeps scans cheap)

Run from the repo root:  python tests/test_sql_files.py   (or: pytest tests)
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = ROOT / "sql"
QUALITY = SQL_DIR / "05_data_quality.sql"
EVALUATION = SQL_DIR / "06_evaluation.sql"

QUALITY_COLUMNS = ("check_name", "failed_rows", "total_rows", "passed")
SILVER_READ = re.compile(r"\bFROM\s+`?\w+\.silver_edits(?:_dedup)?\b`?", re.IGNORECASE)
# ts >= / > TIMESTAMP_SUB(CURRENT_TIMESTAMP(), ...) or TIMESTAMP(DATE_SUB(...)) etc.
TS_FILTER = re.compile(r"\bts\s*>=?\s*TIMESTAMP", re.IGNORECASE)


def strip_comments(sql: str) -> str:
    return re.sub(r"--[^\n]*", "", sql)


def statements(sql: str) -> list[str]:
    return [s for s in strip_comments(sql).split(";") if s.strip()]


def branches(statement: str) -> list[str]:
    """Top-level UNION ALL branches (good enough for our files)."""
    return re.split(r"\bUNION\s+ALL\b", statement, flags=re.IGNORECASE)


def test_new_sql_files_exist():
    assert QUALITY.is_file()
    assert EVALUATION.is_file()


def test_quality_checks_return_documented_columns():
    stmts = statements(QUALITY.read_text(encoding="utf-8"))
    assert len(stmts) == 1, "05_data_quality.sql must be ONE query (checks joined with UNION ALL)"
    checks = branches(stmts[0])
    assert len(checks) >= 9, f"expected at least 9 checks, found {len(checks)}"
    names = []
    for check in checks:
        assert re.match(r"\s*SELECT\b", check, re.IGNORECASE), check[:80]
        for col in QUALITY_COLUMNS:
            assert re.search(rf"\bAS\s+{col}\b", check, re.IGNORECASE), (
                f"check without '{col}':\n{check[:200]}")
        names.append(re.search(r"'(\w+)'\s+AS\s+check_name", check, re.IGNORECASE).group(1))
    assert len(names) == len(set(names)), f"duplicate check names: {names}"


def test_quality_checks_cover_the_required_checks():
    text = QUALITY.read_text(encoding="utf-8")
    for name in ("null_or_empty_event_id", "duplicate_event_id_raw_silver",
                 "duplicate_event_id_dedup_view", "ts_in_future", "ingest_ts_before_ts_absurd",
                 "bytes_changed_mismatch", "canary_rows_in_dedup_view",
                 "freshness_minutes_since_last_ingest", "bronze_vs_silver_last_hour"):
        assert f"'{name}'" in text, name


def test_evaluation_queries_are_named_and_complete():
    text = EVALUATION.read_text(encoding="utf-8")
    names = re.findall(r"^-- @query: (\w+)\s*$", text, re.MULTILINE)
    assert names == ["latency_percentiles", "throughput", "duplicate_rate", "spikes",
                     "bytes_billed_7d"]
    assert "APPROX_QUANTILES" in text and "publish_ts IS NOT NULL" in text
    assert "`region-europe-west3`.INFORMATION_SCHEMA.JOBS_BY_PROJECT" in text
    assert "total_bytes_billed" in text


def test_every_silver_query_has_a_ts_partition_filter():
    checked = 0
    for path in sorted(SQL_DIR.glob("*.sql")):
        for stmt in statements(path.read_text(encoding="utf-8")):
            for part in branches(stmt):
                reads = len(SILVER_READ.findall(part))
                if not reads:
                    continue
                checked += reads
                filters = len(TS_FILTER.findall(part))
                assert filters >= reads, (
                    f"{path.name}: silver read without a ts partition filter:\n{part.strip()[:300]}")
    assert checked >= 10  # sanity: the regex actually found the silver queries


if __name__ == "__main__":
    import pytest

    raise SystemExit(pytest.main([__file__, "-q"]))
