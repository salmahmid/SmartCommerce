#!/usr/bin/env bash
# Non-destructive BI schema apply for an already-initialized Postgres volume.
# Safe to re-run: mlops/bi/init.sql uses CREATE IF NOT EXISTS / CREATE OR REPLACE VIEW.
# Does not DROP, TRUNCATE, or delete data. Not executed during étape 3.8.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
SCHEMA_FILE="${SCHEMA_FILE:-$ROOT/mlops/bi/init.sql}"

: "${SMARTCOMMERCE_BI_DB_HOST:?}"
: "${SMARTCOMMERCE_BI_DB_PORT:?}"
: "${SMARTCOMMERCE_BI_DB_NAME:?}"
: "${SMARTCOMMERCE_BI_DB_USER:?}"
: "${SMARTCOMMERCE_BI_DB_PASSWORD:?}"

if [ ! -f "$SCHEMA_FILE" ]; then
  echo "ERROR: missing $SCHEMA_FILE" >&2
  exit 1
fi

export PGPASSWORD="$SMARTCOMMERCE_BI_DB_PASSWORD"
psql -v ON_ERROR_STOP=1 \
  -h "$SMARTCOMMERCE_BI_DB_HOST" \
  -p "$SMARTCOMMERCE_BI_DB_PORT" \
  -U "$SMARTCOMMERCE_BI_DB_USER" \
  -d "$SMARTCOMMERCE_BI_DB_NAME" \
  -f "$SCHEMA_FILE"

echo "BI schema apply completed (idempotent statements only)."
