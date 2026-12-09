#!/bin/bash
# Conditional apply of mlops/governance/security/proposed_roles.sql
# Status: PROPOSED — gated by ENABLE_PROPOSED_ROLES=true
# Does NOT run from postgres docker-entrypoint by default.
# Does NOT change CONNECT_JDBC_USER / Salma JDBC identity.
# Passwords for new reader roles must be set by operators (ALTER ROLE) — no secrets here.
set -euo pipefail

if [ "${ENABLE_PROPOSED_ROLES:-false}" != "true" ]; then
  echo "ENABLE_PROPOSED_ROLES!=true — skipping proposed roles (collective validation required)"
  exit 0
fi

HOST="${POSTGRES_HOST:-postgres}"
USER="${POSTGRES_USER:?}"
SQL_FILE="${PROPOSED_ROLES_SQL:-/schemas/governance/proposed_roles.sql}"

if [ ! -f "$SQL_FILE" ]; then
  echo "ERROR: missing $SQL_FILE" >&2
  exit 1
fi

echo "Applying proposed roles (PROPOSED) via $SQL_FILE"
# Note: proposed_roles.sql keeps many GRANTs commented; this script only runs
# the CREATE ROLE IF NOT EXISTS block that is active. Full grants need uncomment
# + collective approval before production use.
psql -v ON_ERROR_STOP=1 -h "$HOST" -U "$USER" -d postgres -f "$SQL_FILE"
echo "proposed roles script finished — set reader passwords and uncomment GRANTs before use"
