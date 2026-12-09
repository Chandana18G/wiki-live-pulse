#!/usr/bin/env bash
# Wikipedia Live Pulse - run the data quality checks (sql/05_data_quality.sql).
#
# Run from anywhere in Google Cloud Shell:
#   gcloud config set project <YOUR_PROJECT_ID>
#   bash scripts/run_quality_checks.sh
#   BQ_DATASET=wiki_test bash scripts/run_quality_checks.sh   # other dataset
#
# Prints one row per check and exits 1 if any check failed (2 if bq itself failed),
# so it can be used in a scheduled job or CI step.
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-$(gcloud config get-value project 2>/dev/null || true)}"
REGION="${REGION:-europe-west3}"          # Frankfurt (dataset location)
DATASET="${DATASET:-${BQ_DATASET:-wiki}}" # same variable names as the other scripts
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SQL_FILE="$ROOT/sql/05_data_quality.sql"

# Older gcloud versions print "(unset)" instead of nothing.
if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "(unset)" ]]; then
  echo "No project set. Run: gcloud config set project <YOUR_PROJECT_ID>" >&2
  exit 2
fi

# The SQL files use the dataset name "wiki" (like sql/01-04); swap it for $DATASET.
render_sql() {
  sed -e "s/\bwiki\./${DATASET}./g" \
      -e "s/region-europe-west3/region-${REGION}/g" \
      -e "s/'wiki'/'${DATASET}'/g" "$1"
}

echo "== Data quality checks   project ${PROJECT_ID} | region ${REGION} | dataset ${DATASET}"

if ! RESULT="$(render_sql "$SQL_FILE" | bq --project_id="$PROJECT_ID" --location="$REGION" \
      --quiet --headless query --use_legacy_sql=false --format=csv --max_rows=1000)"; then
  echo "bq query failed:" >&2
  echo "$RESULT" >&2
  exit 2
fi

# Pretty-print the CSV (check_name,failed_rows,total_rows,passed).
if command -v column >/dev/null 2>&1; then
  echo "$RESULT" | column -t -s,
else
  echo "$RESULT"
fi

FAILED="$(echo "$RESULT" | awk -F, 'NR > 1 && tolower($4) != "true" { print $1 }')"
echo
if [[ -n "$FAILED" ]]; then
  echo "FAILED checks:"
  echo "$FAILED" | sed 's/^/  - /'
  exit 1
fi
echo "All checks passed."
