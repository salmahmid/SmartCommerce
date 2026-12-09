#!/bin/bash
# Applies monitoring.streaming_health schema to the BI database on first Postgres init.
# Idempotent CREATE IF NOT EXISTS — no DROP/TRUNCATE.
# Targets POSTGRES_BI_DB only (never source Kafka DB or Airflow/MLflow metadata DBs).
# Status: IMPLEMENTED (init hook) — APPLICATION ON REAL DB = collective validation pending
set -euo pipefail

SCHEMA_FILE="/schemas/monitoring/streaming_health_schema.sql"
if [ ! -f "$SCHEMA_FILE" ]; then
  echo "ERROR: monitoring schema missing at $SCHEMA_FILE" >&2
  exit 1
fi

echo "Applying monitoring schema to ${POSTGRES_BI_DB}"
psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${POSTGRES_BI_DB}" \
  -f "$SCHEMA_FILE"

echo "monitoring schema init completed"
