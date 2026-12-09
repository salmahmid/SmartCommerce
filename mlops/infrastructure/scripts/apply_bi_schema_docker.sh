#!/bin/sh
# Idempotent BI schema apply used by the bi-schema-init Compose service.
# Targets the shared Postgres via Docker DNS. No DROP/TRUNCATE.
set -eu

SCHEMA_FILE="/schemas/bi/init.sql"
HOST="${POSTGRES_HOST:-postgres}"
USER="${POSTGRES_USER:?}"
DB="${POSTGRES_BI_DB:?}"
BI_USER="${POSTGRES_BI_USER:-bi_writer}"

if [ ! -f "$SCHEMA_FILE" ]; then
  echo "ERROR: missing $SCHEMA_FILE" >&2
  exit 1
fi

echo "Applying BI schema to ${DB} on ${HOST}"
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d "$DB" -f "$SCHEMA_FILE"
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d "$DB" <<EOSQL
GRANT USAGE ON SCHEMA bi TO ${BI_USER};
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bi TO ${BI_USER};
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bi TO ${BI_USER};
ALTER DEFAULT PRIVILEGES IN SCHEMA bi
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ${BI_USER};
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.pipeline_metrics TO ${BI_USER};
EOSQL

echo "bi-schema-init completed"
