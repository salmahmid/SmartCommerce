#!/usr/bin/env bash
# Static validation of the root SmartCommerce Compose file.
# Never pulls, builds, creates, starts, or removes resources.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT"

COMPOSE_FILE="${COMPOSE_FILE:-docker-compose.yml}"
if [ ! -f "$COMPOSE_FILE" ]; then
  echo "ERROR: missing $COMPOSE_FILE" >&2
  exit 1
fi

# Temporary fictitious values for required interpolation. Not written to disk as .env.
export COMPOSE_PROJECT_NAME="${COMPOSE_PROJECT_NAME:-smartcommerce}"
export HOST_BIND="${HOST_BIND:-127.0.0.1}"
export POSTGRES_USER="${POSTGRES_USER:-smartcommerce}"
export POSTGRES_PASSWORD="${POSTGRES_PASSWORD:-validate_only_postgres}"
export POSTGRES_DB="${POSTGRES_DB:-smartcommerce}"
export POSTGRES_BI_PASSWORD="${POSTGRES_BI_PASSWORD:-validate_only_bi}"
export POSTGRES_AIRFLOW_PASSWORD="${POSTGRES_AIRFLOW_PASSWORD:-validate_only_airflow}"
export POSTGRES_MLFLOW_PASSWORD="${POSTGRES_MLFLOW_PASSWORD:-validate_only_mlflow}"
export POSTGRES_SUPERSET_PASSWORD="${POSTGRES_SUPERSET_PASSWORD:-validate_only_superset}"
export CONNECT_JDBC_PASSWORD="${CONNECT_JDBC_PASSWORD:-validate_only_jdbc}"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="${AIRFLOW__DATABASE__SQL_ALCHEMY_CONN:-postgresql+psycopg2://airflow:validate_only_airflow@postgres:5432/smartcommerce_airflow}"
export AIRFLOW__CORE__FERNET_KEY="${AIRFLOW__CORE__FERNET_KEY:-validate_only_fernet_key_32bytes_pad!!}"
export AIRFLOW__WEBSERVER__SECRET_KEY="${AIRFLOW__WEBSERVER__SECRET_KEY:-validate_only_webserver_secret}"
export AIRFLOW_ADMIN_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-validate_only_airflow_admin}"
export MLFLOW_BACKEND_STORE_URI="${MLFLOW_BACKEND_STORE_URI:-postgresql://mlflow:validate_only_mlflow@postgres:5432/smartcommerce_mlflow}"
export SUPERSET_SECRET_KEY="${SUPERSET_SECRET_KEY:-validate_only_superset_secret}"
export SUPERSET_ADMIN_PASSWORD="${SUPERSET_ADMIN_PASSWORD:-validate_only_superset_admin}"
export SQLALCHEMY_DATABASE_URI="${SQLALCHEMY_DATABASE_URI:-postgresql+psycopg2://superset:validate_only_superset@postgres:5432/smartcommerce_superset}"
export GF_SECURITY_ADMIN_PASSWORD="${GF_SECURITY_ADMIN_PASSWORD:-validate_only_grafana_admin}"

DC=(docker compose -f "$COMPOSE_FILE")

echo "== docker compose version =="
docker compose version

echo "== quiet config (base / shared postgres) =="
"${DC[@]}" config --quiet
echo "OK base"

validate_profiles() {
  local label="$1"
  shift
  local args=()
  local p
  for p in "$@"; do
    args+=(--profile "$p")
  done
  echo "== quiet config (${label}) =="
  "${DC[@]}" "${args[@]}" config --quiet
  echo "OK ${label}"
}

validate_profiles "streaming" streaming
validate_profiles "orchestration" orchestration
validate_profiles "mlops" mlops
validate_profiles "bi" bi
validate_profiles "monitoring" monitoring
validate_profiles "collector" collector
validate_profiles "governance-roles" governance-roles
validate_profiles "orchestration+mlops" orchestration mlops
validate_profiles "bi+monitoring" bi monitoring
validate_profiles "streaming+orchestration" streaming orchestration
validate_profiles "full demo profiles" streaming orchestration mlops bi monitoring collector governance-roles

echo "== services / profiles listing (names only) =="
echo "services:"
"${DC[@]}" --profile streaming --profile orchestration --profile mlops --profile bi --profile monitoring --profile collector --profile governance-roles config --services | sort
echo "profiles:"
"${DC[@]}" --profile streaming --profile orchestration --profile mlops --profile bi --profile monitoring --profile collector --profile governance-roles config --profiles | sort

echo "== validate_compose.sh completed (STATIC VALIDATED only) =="
