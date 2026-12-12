#!/usr/bin/env bash
# Stop only SmartCommerce local Airflow PIDs recorded under AIRFLOW_HOME/run.
set -euo pipefail

AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/.local/share/smartcommerce-airflow}"
RUN_DIR="$AIRFLOW_HOME/run"

stop_one() {
  local name="$1"
  local pidfile="$RUN_DIR/${name}.pid"
  if [ ! -f "$pidfile" ]; then
    echo "${name}_not_recorded"
    return 0
  fi
  local pid
  pid="$(cat "$pidfile")"
  if [ -z "$pid" ]; then
    rm -f "$pidfile"
    echo "${name}_empty_pidfile"
    return 0
  fi
  if ! kill -0 "$pid" 2>/dev/null; then
    rm -f "$pidfile"
    echo "${name}_already_stopped pid=${pid}"
    return 0
  fi
  local cmd
  cmd="$(ps -p "$pid" -o args= || true)"
  case "$cmd" in
    *airflow*)
      kill "$pid" || true
      for _ in 1 2 3 4 5 6 7 8 9 10; do
        if ! kill -0 "$pid" 2>/dev/null; then
          break
        fi
        sleep 1
      done
      if kill -0 "$pid" 2>/dev/null; then
        kill -9 "$pid" || true
      fi
      echo "${name}_stopped pid=${pid}"
      ;;
    *)
      echo "ERROR: refuse to stop pid ${pid}; command is not Airflow: ${cmd}" >&2
      return 1
      ;;
  esac
  rm -f "$pidfile"
}

stop_one dag-processor
stop_one scheduler
stop_one api-server
