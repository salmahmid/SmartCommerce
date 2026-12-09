#!/bin/bash
# Applies mlops/bi/init.sql to the BI database on first Postgres data-dir init.
# For existing volumes, use mlops/infrastructure/scripts/apply_bi_schema.sh instead.
set -euo pipefail

SCHEMA_FILE="/schemas/bi/init.sql"
if [ ! -f "$SCHEMA_FILE" ]; then
  echo "ERROR: BI schema file missing at $SCHEMA_FILE" >&2
  exit 1
fi

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${POSTGRES_BI_DB}" \
  -f "$SCHEMA_FILE"

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "${POSTGRES_BI_DB}" <<EOSQL
GRANT USAGE ON SCHEMA bi TO ${POSTGRES_BI_USER};
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bi TO ${POSTGRES_BI_USER};
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA bi TO ${POSTGRES_BI_USER};
ALTER DEFAULT PRIVILEGES IN SCHEMA bi
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO ${POSTGRES_BI_USER};
GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.pipeline_metrics TO ${POSTGRES_BI_USER};
EOSQL
