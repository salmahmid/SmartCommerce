#!/usr/bin/env bash
# MLflow server entrypoint.
# Prefer an image built from Dockerfile.mlflow (psycopg v3 baked in).
# pip-at-start is opt-in via MLFLOW_ALLOW_PIP_AT_START=true (INT-08 bridge only).
set -euo pipefail

if [ "${MLFLOW_ALLOW_PIP_AT_START:-false}" = "true" ]; then
  echo "WARNING: MLFLOW_ALLOW_PIP_AT_START=true — installing psycopg[binary] at start (non-reproducible)"
  pip install --no-cache-dir 'psycopg[binary]==3.2.3'
fi


# MLflow 3.5+: Host-header allowlist via MLFLOW_SERVER_ALLOWED_HOSTS (Compose default:
# localhost:*,127.0.0.1:*). Do not set "*" unless explicitly approved.
extra_args=()
if [ -n "${MLFLOW_SERVER_ALLOWED_HOSTS:-}" ]; then
  extra_args+=(--allowed-hosts "${MLFLOW_SERVER_ALLOWED_HOSTS}")
fi

# Proxy artifact I/O through the tracking server so host/WSL clients can upload
# without sharing the container-local path. Destination stays on the named volume.
artifact_root="${MLFLOW_DEFAULT_ARTIFACT_ROOT:-/mlflow/artifacts}"
# If a filesystem path is configured, serve it via mlflow-artifacts:/ proxy.
if [[ "${artifact_root}" == /* ]]; then
  artifacts_destination="${artifact_root}"
  default_artifact_root="mlflow-artifacts:/"
else
  artifacts_destination="${MLFLOW_ARTIFACTS_DESTINATION:-/mlflow/artifacts}"
  default_artifact_root="${artifact_root}"
fi

exec mlflow server \
  --host 0.0.0.0 \
  --port 5000 \
  --backend-store-uri "${MLFLOW_BACKEND_STORE_URI:?}" \
  --serve-artifacts \
  --artifacts-destination "${artifacts_destination}" \
  --default-artifact-root "${default_artifact_root}" \
  "${extra_args[@]}"
