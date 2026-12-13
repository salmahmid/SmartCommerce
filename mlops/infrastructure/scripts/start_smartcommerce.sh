#!/usr/bin/env bash
# Start SmartCommerce hybrid services for Amal WSL.
# Reuses existing containers. Never pull, build, recreate, prune, or down.
# Never triggers a DAG and never re-injects Kafka transactions.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-/home/amald/projects/SmartCommerce}"
MODE=""
PLAN_ONLY=0
RESERVE_BYTES=$((14 * 1024 * 1024 * 1024))
MIN_AVAIL_MIB="${SMARTCOMMERCE_MIN_AVAIL_MIB:-768}"
AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/smartcommerce-airflow}"
PUBLISH_PY="${SMARTCOMMERCE_PUBLISH_PYTHON:-$HOME/.venvs/smartcommerce-mlops-publish/bin/python}"
AIRFLOW_PY="${SMARTCOMMERCE_AIRFLOW_PYTHON:-$HOME/.venvs/smartcommerce-airflow/bin/python}"

usage() {
  cat <<'EOF'
Usage: start_smartcommerce.sh --mode bi|ml|streaming|orchestration|demo [--plan-only]

Modes:
  bi              PostgreSQL + Grafana + Superset
  ml              PostgreSQL + MLflow
  streaming       PostgreSQL + Kafka + Connect + Grafana + host collector
  orchestration   PostgreSQL + local Airflow 3.4.1 (API, scheduler, DAG processor)
  demo            Controlled sequential start/verify of demonstration services

Options:
  --mode MODE     Required
  --plan-only     Print planned actions without starting anything
  --dry-run       Alias of --plan-only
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
  bi|ml|streaming|orchestration|demo) ;;
  *)
    echo "ERROR: unsupported mode $MODE" >&2
    exit 2
    ;;
esac

cd "$ROOT"

compose() {
  docker compose --env-file "$ROOT/.env" -f "$ROOT/docker-compose.yml" "$@"
}

log() { printf '%s\n' "$*"; }
plan() { log "PLAN: $*"; }

avail_bytes() {
  df -B1 /mnt/c | awk 'NR==2 {print $4}'
}

avail_mib() {
  awk '/MemAvailable:/ {print int($2/1024)}' /proc/meminfo
}

service_health() {
  local name="$1"
  docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' "$name" 2>/dev/null || echo missing
}

container_running() {
  local name="$1"
  [ "$(docker inspect --format '{{.State.Running}}' "$name" 2>/dev/null || echo false)" = "true" ]
}

pid_alive() {
  local pidfile="$1"
  [ -f "$pidfile" ] || return 1
  local pid
  pid="$(cat "$pidfile")"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null
}

check_prereqs() {
  log "== preflight =="
  command -v docker >/dev/null || { echo "ERROR: docker unavailable" >&2; exit 2; }
  docker info >/dev/null 2>&1 || { echo "ERROR: docker daemon unavailable" >&2; exit 2; }
  [ -f "$ROOT/docker-compose.yml" ] || { echo "ERROR: docker-compose.yml missing" >&2; exit 2; }
  [ -f "$ROOT/.env" ] || { echo "ERROR: .env missing (local only, never commit)" >&2; exit 2; }
  [ -x "$ROOT/.venv/bin/python" ] || { echo "ERROR: project .venv missing" >&2; exit 2; }
  [ -x "$PUBLISH_PY" ] || { echo "ERROR: publication venv missing" >&2; exit 2; }
  [ -x "$AIRFLOW_PY" ] || { echo "ERROR: Airflow venv missing" >&2; exit 2; }
  [ -x "$ROOT/mlops/infrastructure/scripts/airflow_local_start.sh" ] || { echo "ERROR: airflow_local_start.sh missing" >&2; exit 2; }
  [ -x "$ROOT/mlops/infrastructure/scripts/collector_local.sh" ] || { echo "ERROR: collector_local.sh missing" >&2; exit 2; }

  local free
  free="$(avail_bytes)"
  log "disk_free_bytes=$free"
  log "disk_reserve_bytes=$RESERVE_BYTES"
  if [ "$free" -lt "$RESERVE_BYTES" ]; then
    echo "ERROR: free disk below 14 Gio reserve" >&2
    exit 3
  fi
  log "mem_available_mib=$(avail_mib)"
}

wait_postgres() {
  local i
  for i in $(seq 1 40); do
    if [ "$(service_health smartcommerce-postgres-1)" = "healthy" ]; then
      log "postgres_healthy"
      return 0
    fi
    if [ "$PLAN_ONLY" -eq 1 ]; then
      plan "wait until smartcommerce-postgres-1 is healthy"
      return 0
    fi
    sleep 3
  done
  echo "ERROR: postgres not healthy" >&2
  return 1
}

wait_kafka() {
  local i
  for i in $(seq 1 40); do
    if [ "$(service_health smartcommerce-kafka-1)" = "healthy" ]; then
      log "kafka_healthy"
      return 0
    fi
    if [ "$PLAN_ONLY" -eq 1 ]; then
      plan "wait until smartcommerce-kafka-1 is healthy"
      return 0
    fi
    sleep 3
  done
  echo "ERROR: kafka not healthy" >&2
  return 1
}

connector_running() {
  python3 - <<'PY'
import json, sys, urllib.request
try:
    with urllib.request.urlopen("http://127.0.0.1:8083/connectors/smartcommerce-transactions-raw/status", timeout=5) as resp:
        payload = json.load(resp)
except Exception:
    sys.exit(1)
connector = (payload.get("connector") or {}).get("state")
tasks = payload.get("tasks") or []
ok = connector == "RUNNING" and tasks and all(t.get("state") == "RUNNING" for t in tasks)
print(f"connector_state={connector} tasks={[t.get('state') for t in tasks]}")
sys.exit(0 if ok else 1)
PY
}

compose_up() {
  local profiles="$1"
  shift
  local args=()
  local p
  # shellcheck disable=SC2086
  for p in $profiles; do
    args+=(--profile "$p")
  done
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "docker compose ${args[*]} up -d --no-recreate --no-build --pull never $*"
    return 0
  fi
  compose "${args[@]}" up -d --no-recreate --no-build --pull never "$@"
}

start_postgres() {
  if container_running smartcommerce-postgres-1; then
    log "postgres_already_running"
  else
    compose_up "" postgres
  fi
  wait_postgres
}

start_bi() {
  start_postgres
  compose_up "bi monitoring" bi-schema-init monitoring-schema-init grafana superset
}

start_ml() {
  start_postgres
  compose_up "mlops" mlflow
}

start_streaming() {
  start_postgres
  compose_up "streaming monitoring" kafka
  wait_kafka
  compose_up "streaming monitoring" kafka-connect connect-init grafana monitoring-schema-init
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "verify connector smartcommerce-transactions-raw RUNNING"
    plan "bash mlops/infrastructure/scripts/collector_local.sh publish"
    return 0
  fi
  local i
  for i in $(seq 1 30); do
    if connector_running; then
      break
    fi
    if [ "$i" -eq 30 ]; then
      echo "ERROR: connector not RUNNING" >&2
      return 1
    fi
    sleep 2
  done
  if pid_alive "$AIRFLOW_HOME/run/collector.pid"; then
    log "collector_already_running pid=$(cat "$AIRFLOW_HOME/run/collector.pid")"
  else
    bash "$ROOT/mlops/infrastructure/scripts/collector_local.sh" publish
  fi
}

start_orchestration() {
  start_postgres
  if [ "$PLAN_ONLY" -eq 1 ]; then
    plan "bash mlops/infrastructure/scripts/airflow_local_start.sh"
    plan "do not trigger smartcommerce_e2e"
    return 0
  fi
  if pid_alive "$AIRFLOW_HOME/run/api-server.pid" \
    && pid_alive "$AIRFLOW_HOME/run/scheduler.pid" \
    && pid_alive "$AIRFLOW_HOME/run/dag-processor.pid"; then
    log "airflow_already_running"
    log "api-server pid=$(cat "$AIRFLOW_HOME/run/api-server.pid")"
    log "scheduler pid=$(cat "$AIRFLOW_HOME/run/scheduler.pid")"
    log "dag-processor pid=$(cat "$AIRFLOW_HOME/run/dag-processor.pid")"
  else
    bash "$ROOT/mlops/infrastructure/scripts/airflow_local_start.sh"
  fi
}

start_demo() {
  local avail
  avail="$(avail_mib)"
  log "demo_mem_available_mib=$avail"
  log "demo uses sequential groups and reuses already running services"
  start_bi
  avail="$(avail_mib)"
  if container_running smartcommerce-mlflow-1 || [ "$avail" -ge "$MIN_AVAIL_MIB" ] || [ "$PLAN_ONLY" -eq 1 ]; then
    start_ml
  else
    log "demo_skip_mlflow mem_available_mib=$avail min=$MIN_AVAIL_MIB"
  fi
  avail="$(avail_mib)"
  if container_running smartcommerce-kafka-1 || [ "$avail" -ge "$MIN_AVAIL_MIB" ] || [ "$PLAN_ONLY" -eq 1 ]; then
    start_streaming
  else
    log "demo_skip_streaming mem_available_mib=$avail min=$MIN_AVAIL_MIB"
  fi
  avail="$(avail_mib)"
  if pid_alive "$AIRFLOW_HOME/run/scheduler.pid" || [ "$avail" -ge "$MIN_AVAIL_MIB" ] || [ "$PLAN_ONLY" -eq 1 ]; then
    start_orchestration
  else
    log "demo_skip_airflow mem_available_mib=$avail min=$MIN_AVAIL_MIB"
  fi
}

print_urls() {
  log "== service status =="
  docker compose --env-file "$ROOT/.env" -f "$ROOT/docker-compose.yml" ps --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}' || true
  log "postgres: 127.0.0.1:5433 / BI 127.0.0.1:5434  health=$(service_health smartcommerce-postgres-1)"
  log "kafka: http://127.0.0.1:9092  health=$(service_health smartcommerce-kafka-1)"
  log "connect: http://127.0.0.1:8083  health=$(service_health smartcommerce-kafka-connect-1)"
  log "mlflow: http://127.0.0.1:5000  health=$(service_health smartcommerce-mlflow-1)"
  log "superset: http://127.0.0.1:8088  health=$(service_health smartcommerce-superset-1)"
  log "grafana: http://127.0.0.1:3000  health=$(service_health smartcommerce-grafana-1)"
  log "airflow: http://127.0.0.1:8080"
  if pid_alive "$AIRFLOW_HOME/run/api-server.pid"; then
    log "airflow_api_pid=$(cat "$AIRFLOW_HOME/run/api-server.pid")"
  else
    log "airflow_api_pid=absent"
  fi
  if pid_alive "$AIRFLOW_HOME/run/collector.pid"; then
    log "collector_pid=$(cat "$AIRFLOW_HOME/run/collector.pid")"
  else
    log "collector_pid=absent"
  fi
  log "no DAG was triggered; no Kafka transaction was injected"
}

check_prereqs
case "$MODE" in
  bi) start_bi ;;
  ml) start_ml ;;
  streaming) start_streaming ;;
  orchestration) start_orchestration ;;
  demo) start_demo ;;
esac
print_urls
log "start_smartcommerce.sh completed mode=$MODE plan_only=$PLAN_ONLY"
