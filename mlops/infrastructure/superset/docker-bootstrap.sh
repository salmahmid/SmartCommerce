#!/usr/bin/env bash
# Superset one-shot bootstrap then webserver.
# Prefer an image built from Dockerfile.superset (psycopg2 baked in).
# pip-at-start is opt-in via SUPERSET_ALLOW_PIP_AT_START=true (INT-08 bridge only).
# Does not load demo dashboards. REST bootstrap of SmartCommerce dashboards remains
# SUPERSET IMPORT VALIDATION PENDING — see mlops/superset/MANUAL_BOOTSTRAP.md.
set -euo pipefail

if [ "${SUPERSET_ALLOW_PIP_AT_START:-false}" = "true" ]; then
  echo "WARNING: SUPERSET_ALLOW_PIP_AT_START=true — installing psycopg2-binary at start"
  pip install --no-cache-dir 'psycopg2-binary==2.9.9'
elif ! python -c "import psycopg2" 2>/dev/null; then
  echo "ERROR: psycopg2 missing. Build Dockerfile.superset or set SUPERSET_ALLOW_PIP_AT_START=true" >&2
  exit 1
fi

superset db upgrade
superset fab create-admin \
  --username "${SUPERSET_ADMIN_USERNAME:-admin}" \
  --firstname Smart \
  --lastname Commerce \
  --email "${SUPERSET_ADMIN_EMAIL:-admin@example.invalid}" \
  --password "${SUPERSET_ADMIN_PASSWORD:?SUPERSET_ADMIN_PASSWORD is required}" \
  || true
superset init

exec /bin/sh -c "/usr/bin/run-server.sh"
