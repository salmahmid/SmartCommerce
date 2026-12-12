#!/usr/bin/env bash
set -euo pipefail
PIDFILE="${COLLECTOR_PIDFILE:-$HOME/.local/share/smartcommerce-airflow/run/collector.pid}"
if [ ! -f "$PIDFILE" ]; then
  echo "collector_not_recorded"
  exit 0
fi
pid="$(cat "$PIDFILE")"
if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
  cmd="$(ps -p "$pid" -o args= || true)"
  case "$cmd" in
    *collector*|*mlops.monitoring.collector*|*bash*)
      # The wrapper is bash; kill the process group leader recorded at start.
      kill "$pid" || true
      echo "collector_stopped pid=${pid}"
      ;;
    *)
      echo "ERROR: refuse to stop pid ${pid}; unexpected command: ${cmd}" >&2
      exit 1
      ;;
  esac
fi
rm -f "$PIDFILE"
