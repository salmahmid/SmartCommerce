#!/bin/sh
# One-shot / re-runnable monitoring schema apply against an existing BI database.
# Non-destructive: CREATE IF NOT EXISTS only. No DROP.
# Targets BI DB via Docker DNS. Never touches source/raw or metadata DBs.
set -eu

SCHEMA_FILE="/schemas/monitoring/streaming_health_schema.sql"
HOST="${POSTGRES_HOST:-postgres}"
USER="${POSTGRES_USER:?}"
DB="${POSTGRES_BI_DB:?}"

if [ ! -f "$SCHEMA_FILE" ]; then
  echo "ERROR: missing $SCHEMA_FILE" >&2
  exit 1
fi

echo "Applying monitoring schema to ${DB} on ${HOST}"
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d "$DB" -f "$SCHEMA_FILE"
echo "monitoring-schema-init completed"
