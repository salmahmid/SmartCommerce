#!/usr/bin/env bash
# Host collector loop for Grafana streaming health. Uses the publication venv.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-/home/amald/projects/SmartCommerce}"
PUBLISH_PY="${SMARTCOMMERCE_PUBLISH_PYTHON:-$HOME/.venvs/smartcommerce-mlops-publish/bin/python}"
PIDFILE="${COLLECTOR_PIDFILE:-$HOME/.local/share/smartcommerce-airflow/run/collector.pid}"
LOGFILE="${COLLECTOR_LOGFILE:-$HOME/.local/share/smartcommerce-airflow/logs/collector.log}"
MODE="${1:-publish}"
INTERVAL="${COLLECTOR_INTERVAL_SECONDS:-60}"

mkdir -p "$(dirname "$PIDFILE")" "$(dirname "$LOGFILE")"

if [ -f "$PIDFILE" ]; then
  old="$(cat "$PIDFILE")"
  if [ -n "$old" ] && kill -0 "$old" 2>/dev/null; then
    echo "collector_already_running pid=${old}"
    exit 0
  fi
fi

# Load BI credentials into this process without printing them.
eval "$(
  "$ROOT/.venv/bin/python" - <<'PY'
from pathlib import Path
import os, shlex, sys
sys.path.insert(0, os.environ.get("SMARTCOMMERCE_ROOT", "/home/amald/projects/SmartCommerce"))
from mlops.orchestration.compose_env import parse_compose_env
root = Path(os.environ.get("SMARTCOMMERCE_ROOT", "/home/amald/projects/SmartCommerce"))
values = parse_compose_env(root / ".env")
for key in (
    "SMARTCOMMERCE_BI_DB_HOST",
    "SMARTCOMMERCE_BI_DB_PORT",
    "SMARTCOMMERCE_BI_DB_NAME",
    "SMARTCOMMERCE_BI_DB_USER",
    "SMARTCOMMERCE_BI_DB_PASSWORD",
    "SMARTCOMMERCE_BI_DB_SSLMODE",
):
    if values.get(key):
        print(f"export {key}={shlex.quote(values[key])}")
PY
)"

export PYTHONPATH="$ROOT"
export SMARTCOMMERCE_ROOT="$ROOT"

cd "$ROOT"
nohup bash -c '
  while true; do
    "'"$PUBLISH_PY"'" -m mlops.monitoring.collector \
      --mode "'"$MODE"'" \
      --connect-url http://127.0.0.1:8083 \
      --kafka-bootstrap 127.0.0.1:9092 \
      --connector-name smartcommerce-transactions-raw \
      --interval-seconds "'"$INTERVAL"'" \
      --max-iterations 1
    sleep "'"$INTERVAL"'"
  done
' >>"$LOGFILE" 2>&1 &
echo $! >"$PIDFILE"
echo "collector_started pid=$(cat "$PIDFILE") mode=${MODE} interval=${INTERVAL}"
