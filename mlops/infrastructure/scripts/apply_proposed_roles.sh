#!/bin/bash
# Conditional apply of reader roles + least-privilege GRANTs (étape 3.19).
# Gated by ENABLE_PROPOSED_ROLES=true.
# Does NOT change CONNECT_JDBC_USER / Salma JDBC identity.
# Does NOT recreate PostgreSQL. Passwords via env only — never echo secrets.
set -euo pipefail

if [ "${ENABLE_PROPOSED_ROLES:-false}" != "true" ]; then
  echo "ENABLE_PROPOSED_ROLES!=true — skipping proposed roles (collective validation required)"
  exit 0
fi

HOST="${POSTGRES_HOST:-postgres}"
USER="${POSTGRES_USER:?}"
SQL_FILE="${PROPOSED_ROLES_SQL:-/schemas/governance/proposed_roles.sql}"
BI_DB="${POSTGRES_BI_DB:-smartcommerce_bi}"
SOURCE_DB="${POSTGRES_SOURCE_DB:-smartcommerce}"

SUPERSET_READER_PW="${BI_SUPERSET_READER_PASSWORD:-}"
GRAFANA_READER_PW="${GRAFANA_BI_PASSWORD:-}"

if [ -z "$SUPERSET_READER_PW" ] || [ -z "$GRAFANA_READER_PW" ]; then
  echo "ERROR: BI_SUPERSET_READER_PASSWORD and GRAFANA_BI_PASSWORD are required when ENABLE_PROPOSED_ROLES=true" >&2
  exit 1
fi

if [ ! -f "$SQL_FILE" ]; then
  echo "ERROR: missing $SQL_FILE" >&2
  exit 1
fi

echo "Applying proposed roles CREATE from $SQL_FILE"
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d postgres -f "$SQL_FILE"

echo "Setting reader passwords via ALTER ROLE (values not logged)"
# Use dollar-quoting via psql variables to avoid interpolation issues; never print.
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d postgres \
  -v spw="$SUPERSET_READER_PW" -v gpw="$GRAFANA_READER_PW" <<'SQL'
ALTER ROLE bi_superset_reader WITH LOGIN PASSWORD :'spw';
ALTER ROLE bi_grafana_reader WITH LOGIN PASSWORD :'gpw';
ALTER ROLE bi_superset_reader NOSUPERUSER NOCREATEDB NOCREATEROLE;
ALTER ROLE bi_grafana_reader NOSUPERUSER NOCREATEDB NOCREATEROLE;
SQL

echo "Granting least-privilege SELECT on $BI_DB"
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d "$BI_DB" <<'SQL'
GRANT CONNECT ON DATABASE smartcommerce_bi TO bi_superset_reader, bi_grafana_reader;
GRANT USAGE ON SCHEMA bi TO bi_superset_reader;
GRANT USAGE ON SCHEMA public TO bi_grafana_reader;
GRANT USAGE ON SCHEMA monitoring TO bi_grafana_reader;

GRANT SELECT ON
  bi.sales_cube,
  bi.sales_global,
  bi.sales_monthly,
  bi.sales_by_country,
  bi.sales_by_category,
  bi.sales_month_country,
  bi.ml_predictions,
  bi.next_day_forecast
TO bi_superset_reader;

GRANT SELECT ON public.pipeline_metrics TO bi_grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO bi_grafana_reader;

-- Explicit denials for write paths (idempotent)
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA bi FROM bi_superset_reader;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON public.pipeline_metrics FROM bi_grafana_reader;
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA monitoring FROM bi_grafana_reader;
SQL

# Ensure CONNECT privilege is granted at database level (must run from postgres db)
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d postgres <<SQL
GRANT CONNECT ON DATABASE ${BI_DB} TO bi_superset_reader, bi_grafana_reader;
SQL

echo "proposed roles + grants applied (no passwords logged)"
