#!/usr/bin/env bash
# MLflow server entrypoint.
# Prefer an image built from Dockerfile.mlflow (psycopg2 baked in).
# pip-at-start is opt-in via MLFLOW_ALLOW_PIP_AT_START=true (INT-08 bridge only).
set -euo pipefail

if [ "${MLFLOW_ALLOW_PIP_AT_START:-false}" = "true" ]; then
  echo "WARNING: MLFLOW_ALLOW_PIP_AT_START=true — installing psycopg2-binary at start (non-reproducible)"
  pip install --no-cache-dir 'psycopg2-binary==2.9.9'
fi

exec mlflow server \
  --host 0.0.0.0 \
  --port 5000 \
  --backend-store-uri "${MLFLOW_BACKEND_STORE_URI:?}" \
  --default-artifact-root "${MLFLOW_DEFAULT_ARTIFACT_ROOT:-/mlflow/artifacts}"
