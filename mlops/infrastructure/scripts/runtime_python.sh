#!/usr/bin/env bash
# Amal FIX-01 — configure worker Python interpreters WITHOUT touching repo .venv.
#
# Hybrid WSL topology:
#   SMARTCOMMERCE_SPARK_PYTHON    Data Engineering / Analytics / Delta metrics
#   SMARTCOMMERCE_PUBLISH_PYTHON  BI / MLflow / monitoring / collector
#   SMARTCOMMERCE_AIRFLOW_PYTHON  Airflow scheduler / API / DAG processor
#
# When SMARTCOMMERCE_VENV is set (Compose/runtime image default: /opt/sc-runtime/.venv),
# Spark jobs keep using that interpreter unless SMARTCOMMERCE_SPARK_PYTHON overrides it.
#
# NEVER create, delete, replace, or symlink $SMARTCOMMERCE_ROOT/.venv.
# NEVER reuse a host WSL .venv unless SMARTCOMMERCE_VENV explicitly points at it
# (operators must not set that in Compose).
#
# Usage (Airflow BashOperator prefix):
#   source mlops/infrastructure/scripts/runtime_python.sh
# Then invoke: "$SMARTCOMMERCE_SPARK_PYTHON" or "$SMARTCOMMERCE_PUBLISH_PYTHON"
# Prefer modules over scripts/0x_*.sh so scripts/env.sh cannot reset the interpreter.
set -euo pipefail

ROOT="${SMARTCOMMERCE_ROOT:-}"
if [ -z "$ROOT" ]; then
  echo "ERROR: SMARTCOMMERCE_ROOT must be set before runtime_python.sh" >&2
  exit 2
fi

export PYTHONPATH="${ROOT}${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1

# Compose/.env may export the generic path /usr/lib/jvm/java-17-openjdk, which
# does not exist on this WSL host. Prefer a real JDK when the current JAVA_HOME
# cannot launch Spark.
if [ -z "${JAVA_HOME:-}" ] || [ ! -x "${JAVA_HOME}/bin/java" ]; then
  if [ -x /usr/lib/jvm/java-17-openjdk-amd64/bin/java ]; then
    export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
  elif [ -x /usr/lib/jvm/java-17-openjdk-arm64/bin/java ]; then
    export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-arm64
  elif [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
    :
  else
    echo "ERROR: JAVA_HOME must point to an existing JDK 17 on the Airflow worker" >&2
    exit 2
  fi
fi
export PATH="${JAVA_HOME}/bin:${PATH}"

if [ -n "${SMARTCOMMERCE_SPARK_PYTHON:-}" ]; then
  SPARK_PY="${SMARTCOMMERCE_SPARK_PYTHON}"
elif [ -n "${SMARTCOMMERCE_VENV:-}" ]; then
  SPARK_PY="${SMARTCOMMERCE_VENV}/bin/python"
elif [ -x "${ROOT}/.venv/bin/python" ]; then
  SPARK_PY="${ROOT}/.venv/bin/python"
elif [ -n "${PYSPARK_PYTHON:-}" ]; then
  SPARK_PY="${PYSPARK_PYTHON}"
else
  echo "ERROR: set SMARTCOMMERCE_SPARK_PYTHON, SMARTCOMMERCE_VENV, or provide ${ROOT}/.venv/bin/python" >&2
  exit 2
fi

if [ ! -x "$SPARK_PY" ]; then
  echo "ERROR: Spark python not executable: $SPARK_PY" >&2
  exit 2
fi

if [ -n "${SMARTCOMMERCE_PUBLISH_PYTHON:-}" ]; then
  PUBLISH_PY="${SMARTCOMMERCE_PUBLISH_PYTHON}"
elif [ -x "${HOME}/.venvs/smartcommerce-mlops-publish/bin/python" ]; then
  PUBLISH_PY="${HOME}/.venvs/smartcommerce-mlops-publish/bin/python"
else
  PUBLISH_PY="$SPARK_PY"
fi

if [ ! -x "$PUBLISH_PY" ]; then
  echo "ERROR: publication python not executable: $PUBLISH_PY" >&2
  exit 2
fi

export SMARTCOMMERCE_SPARK_PYTHON="$SPARK_PY"
export SMARTCOMMERCE_PUBLISH_PYTHON="$PUBLISH_PY"
export PYSPARK_PYTHON="$SPARK_PY"
export PYSPARK_DRIVER_PYTHON="$SPARK_PY"
export PATH="$(dirname "$SPARK_PY"):${PATH}"

# Hard guarantee: never materialize a .venv link/dir as a side effect of this script.
# (No ln/mkdir targeting ${ROOT}/.venv.)
