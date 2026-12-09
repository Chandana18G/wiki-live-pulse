#!/usr/bin/env bash
# Wikipedia Live Pulse - run the evaluation queries (sql/06_evaluation.sql) and save
# each result as CSV for the report.
#
# Run from anywhere in Google Cloud Shell:
#   gcloud config set project <YOUR_PROJECT_ID>
#   bash scripts/run_evaluation.sh
#
# Output: evaluation/results/<UTC timestamp>_<query name>.csv, one file per
# "-- @query: <name>" block in sql/06_evaluation.sql.
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"          # Frankfurt (dataset location)
DATASET="${DATASET:-${BQ_DATASET:-wiki}}" # same variable names as the other scripts
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SQL_FILE="$ROOT/sql/06_evaluation.sql"
OUT_DIR="$ROOT/evaluation/results"
STAMP="$(date -u +%Y%m%d-%H%M%S)"

# Older gcloud versions print "(unset)" instead of nothing.
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 1
fi

# The SQL files use the dataset name "wiki" (like sql/01-04); swap it for $DATASET.
render_sql() {
  sed -e "s/\bwiki\./${DATASET}./g" \
      -e "s/region-europe-west3/region-${REGION}/g" \
      -e "s/'wiki'/'${DATASET}'/g" "$1"
}

mkdir -p "$OUT_DIR"
WORK="$(mktemp -d)"
trap 'rm -rf "$WORK"' EXIT

# Split the file into one .sql per "-- @query: <name>" block (text before the first
# marker and comment-only blocks such as (e) are not queries).
render_sql "$SQL_FILE" | awk -v dir="$WORK" '
  /^-- @query:/ { name = $3; out = dir "/" name ".sql"; print name >> (dir "/_names"); next }
  out != ""     { print > out }
'

echo "== Evaluation   project ${PROJECT_ID} | region ${REGION} | dataset ${DATASET}"
FAILED=0
while read -r name; do
  out="$OUT_DIR/${STAMP}_${name}.csv"
  echo "-- ${name}"
  if bq --project_id="$PROJECT_ID" --location="$REGION" --quiet --headless \
       query --use_legacy_sql=false --format=csv --max_rows=100000 \
       < "$WORK/${name}.sql" > "$out"; then
    if command -v column >/dev/null 2>&1; then column -t -s, "$out"; else cat "$out"; fi
    echo "   saved $out"
  else
    echo "   FAILED (see message above / in $out)" >&2
    FAILED=1
  fi
  echo
done < "$WORK/_names"

if [[ "$FAILED" -ne 0 ]]; then
  echo "Some evaluation queries failed." >&2
  exit 1
fi
echo "Done. CSV files in $OUT_DIR (prefix ${STAMP}_)."
