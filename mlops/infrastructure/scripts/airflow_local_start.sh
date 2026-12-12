#!/usr/bin/env bash
# Start local Airflow 3.4.1 processes for SmartCommerce. Does not touch foreign PIDs.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-/home/amald/projects/SmartCommerce}"
AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/smartcommerce-airflow}"
PYTHON="${SMARTCOMMERCE_AIRFLOW_PYTHON:-$HOME/.venvs/smartcommerce-airflow/bin/python}"
AIRFLOW_BIN="$(dirname "$PYTHON")/airflow"

"$PYTHON" "$ROOT/mlops/infrastructure/scripts/airflow_local_prepare.py"

set -a
# shellcheck disable=SC1091
source "$AIRFLOW_HOME/generated.env"
set +a

export AIRFLOW_HOME
export PATH="$(dirname "$PYTHON"):${JAVA_HOME}/bin:${PATH}"

mkdir -p "$AIRFLOW_HOME/logs" "$AIRFLOW_HOME/run"

if [ ! -x "$AIRFLOW_BIN" ]; then
  echo "ERROR: airflow binary missing: $AIRFLOW_BIN" >&2
  exit 2
fi

"$AIRFLOW_BIN" db migrate

# Create the demo admin if absent. Password is not echoed.
if ! "$AIRFLOW_BIN" users list 2>/dev/null | awk 'NR>2 {print $2}' | grep -qx "$AIRFLOW_ADMIN_USERNAME"; then
  "$AIRFLOW_BIN" users create \
    --username "$AIRFLOW_ADMIN_USERNAME" \
    --password "$AIRFLOW_ADMIN_PASSWORD" \
    --firstname Amal \
    --lastname MLOps \
    --role Admin \
    --email "$AIRFLOW_ADMIN_EMAIL" >/dev/null
fi

start_one() {
  local name="$1"
  shift
  local pidfile="$AIRFLOW_HOME/run/${name}.pid"
  local logfile="$AIRFLOW_HOME/logs/${name}.log"
  if [ -f "$pidfile" ]; then
    local old
    old="$(cat "$pidfile")"
    if [ -n "$old" ] && kill -0 "$old" 2>/dev/null; then
      echo "${name}_already_running pid=${old}"
      return 0
    fi
  fi
  nohup "$@" >>"$logfile" 2>&1 &
  echo $! >"$pidfile"
  echo "${name}_started pid=$(cat "$pidfile")"
}

start_one api-server "$AIRFLOW_BIN" api-server --host 127.0.0.1 --port 8080
start_one scheduler "$AIRFLOW_BIN" scheduler
start_one dag-processor "$AIRFLOW_BIN" dag-processor

echo "airflow_url=http://127.0.0.1:8080"
echo "airflow_home=$AIRFLOW_HOME"
