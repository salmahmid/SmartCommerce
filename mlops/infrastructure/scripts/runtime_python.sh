#!/usr/bin/env bash
# Amal FIX-01 — configure container/host worker Python WITHOUT touching repo .venv.
#
# When SMARTCOMMERCE_VENV is set (Compose/runtime image default: /opt/sc-runtime/.venv),
# export PYSPARK_PYTHON / PYSPARK_DRIVER_PYTHON to that interpreter.
#
# NEVER create, delete, replace, or symlink $SMARTCOMMERCE_ROOT/.venv.
# NEVER reuse a host WSL .venv unless SMARTCOMMERCE_VENV explicitly points at it
# (operators must not set that in Compose).
#
# Usage (Airflow BashOperator prefix):
#   source mlops/infrastructure/scripts/runtime_python.sh
# Then invoke: "$PYSPARK_PYTHON" -m …
# Prefer modules over scripts/0x_*.sh so scripts/env.sh cannot reset the interpreter.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-}"
if [ -z "$ROOT" ]; then
  echo "ERROR: SMARTCOMMERCE_ROOT must be set before runtime_python.sh" >&2
  exit 2
fi

export PYTHONPATH="${ROOT}${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

if [ -z "${JAVA_HOME:-}" ]; then
  echo "ERROR: JAVA_HOME must be set on the Airflow worker" >&2
  exit 2
fi
export PATH="${JAVA_HOME}/bin:${PATH}"

VENV="${SMARTCOMMERCE_VENV:-}"
if [ -n "$VENV" ]; then
  PY="${VENV}/bin/python"
  if [ ! -x "$PY" ]; then
    echo "ERROR: SMARTCOMMERCE_VENV python not executable: $PY" >&2
    exit 2
  fi
  export PYSPARK_PYTHON="$PY"
  export PYSPARK_DRIVER_PYTHON="$PY"
  export PATH="${VENV}/bin:${PATH}"
else
  # Host hybrid / local plan: allow existing project .venv without creating it.
  if [ -x "${ROOT}/.venv/bin/python" ]; then
    export PYSPARK_PYTHON="${ROOT}/.venv/bin/python"
    export PYSPARK_DRIVER_PYTHON="${ROOT}/.venv/bin/python"
    export PATH="${ROOT}/.venv/bin:${PATH}"
  elif [ -z "${PYSPARK_PYTHON:-}" ]; then
    echo "ERROR: set SMARTCOMMERCE_VENV or provide ${ROOT}/.venv/bin/python" >&2
    exit 2
  fi
fi

# Hard guarantee: never materialize a .venv link/dir as a side effect of this script.
# (No ln/mkdir targeting ${ROOT}/.venv.)
