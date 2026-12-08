-- Wikipedia Live Pulse: schema changes for tables that already exist.
-- Safe to run any number of times (IF NOT EXISTS). Run BEFORE deploying a processor
-- that writes the new columns, otherwise BigQuery rejects its rows.
-- infra/setup.sh and infra/deploy.sh (processor target) run this automatically.

-- Pub/Sub publish time: splits latency into source->Pub/Sub and Pub/Sub->BigQuery.
-- Older rows keep NULL here.
ALTER TABLE wiki.silver_edits ADD COLUMN IF NOT EXISTS publish_ts TIMESTAMP
  OPTIONS (description = 'Pub/Sub publish time (server-assigned)');
