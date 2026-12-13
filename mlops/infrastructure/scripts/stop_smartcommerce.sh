#!/usr/bin/env bash
# Stop selected SmartCommerce processes and Compose services.
# Never docker compose down, never delete containers/volumes, never generic pkill.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-/home/amald/projects/SmartCommerce}"
MODE=""
PLAN_ONLY=0
FORCE=0
STOP_POSTGRES=0
AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/smartcommerce-airflow}"
AIRFLOW_BIN="${SMARTCOMMERCE_AIRFLOW_BIN:-$HOME/.venvs/smartcommerce-airflow/bin/airflow}"

usage() {
  cat <<'EOF'
Usage: stop_smartcommerce.sh --mode bi|ml|streaming|orchestration|demo|all [--plan-only] [--force] [--stop-postgres]

Modes stop only SmartCommerce components for that group.
  bi              Grafana + Superset
  ml              MLflow
  streaming       host collector + Kafka Connect + Kafka
  orchestration   local Airflow PIDs recorded under AIRFLOW_HOME/run
  demo|all        collector, Airflow, Grafana, Superset, MLflow, Connect, Kafka

PostgreSQL stays up unless --stop-postgres is passed.
Active DAG runs block the stop unless --force is passed.
EOF
}

while [ $# -gt 0 ]; do
  case "$1" in
    --mode)
      MODE="${2:-}"
      shift 2
      ;;
    --plan-only|--dry-run)
      PLAN_ONLY=1
      shift
      ;;
    --force)
      FORCE=1
      shift
      ;;
    --stop-postgres)
      STOP_POSTGRES=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [ -z "$MODE" ]; then
  echo "ERROR: --mode is required" >&2
  usage >&2
  exit 2
fi

case "$MODE" in
  bi|ml|streaming|orchestration|demo|all) ;;
  *)
    echo "ERROR: unsupported mode $MODE" >&2
    exit 2
    ;;
esac

cd "$ROOT"

log() { printf '%s\n' "$*"; }
plan() { log "PLAN: $*"; }

active_dag_runs() {
  if [ ! -x "$AIRFLOW_BIN" ]; then
    return 1
  fi
  if [ ! -f "$AIRFLOW_HOME/generated.env" ]; then
    return 1
  fi
  set -a
  # shellcheck disable=SC1091
  source "$AIRFLOW_HOME/generated.env"
  set +a
  "$AIRFLOW_BIN" dags list-runs smartcommerce_e2e -o json 2>/dev/null | python3 -c '
import json, sys
try:
    rows = json.load(sys.stdin)
except Exception:
    sys.exit(1)
active = []
for row in rows:
    state = (row.get("state") or "").lower()
    if state in {"running", "queued", "restarting"}:
        active.append(row.get("dag_run_id") or row.get("run_id") or "?")
print(" ".join(active))
sys.exit(0 if active else 1)
'
}

refuse_if_active_dag() {
  local active=""
  if active="$(active_dag_runs)"; then
    if [ -n "$active" ]; then
      if [ "$FORCE" -eq 1 ]; then
        log "WARNING: active DAG runs present: $active ( --force )"
        return 0
      fi
      echo "ERROR: active DAG run(s) would be interrupted: $active" >&2
      echo "Re-run with --force only after confirming the demonstration can wait." >&2
      exit 4
    fi
  fi
  log "no_active_dag_run"
}

stop_collector() {
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "bash mlops/infrastructure/scripts/collector_local_stop.sh"
    return 0
  fi
  bash "$ROOT/mlops/infrastructure/scripts/collector_local_stop.sh"
}

stop_airflow() {
  refuse_if_active_dag
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "bash mlops/infrastructure/scripts/airflow_local_stop.sh"
    return 0
  fi
  bash "$ROOT/mlops/infrastructure/scripts/airflow_local_stop.sh"
}

compose_stop() {
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "docker compose stop $*"
    return 0
  fi
  docker compose --env-file "$ROOT/.env" -f "$ROOT/docker-compose.yml" stop "$@"
}

case "$MODE" in
  bi)
    compose_stop grafana superset
    ;;
  ml)
    compose_stop mlflow
    ;;
  streaming)
    stop_collector
    compose_stop kafka-connect kafka
    ;;
  orchestration)
    stop_airflow
    ;;
  demo|all)
    stop_collector
    stop_airflow
    compose_stop grafana superset mlflow kafka-connect kafka
    ;;
esac

if [ "$STOP_POSTGRES" -eq 1 ]; then
  compose_stop postgres
else
  log "postgres_left_running"
fi

log "no container or volume was removed"
log "stop_smartcommerce.sh completed mode=$MODE plan_only=$PLAN_ONLY"
