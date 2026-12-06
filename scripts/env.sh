#!/usr/bin/env bash
# BASH_SOURCE is set when bash runs or sources this file. zsh leaves it empty
# and records the sourced path in %x.
if [ -n "${ZSH_VERSION:-}" ]; then
  _ENV_FILE="${(%):-%x}"
else
  _ENV_FILE="${BASH_SOURCE[0]}"
fi
ROOT="$(cd "$(dirname "$_ENV_FILE")/.." && pwd)"
export SMARTCOMMERCE_ROOT="$ROOT"
export JAVA_HOME="${JAVA_HOME:-/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home}"
export PATH="$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$ROOT/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$ROOT/.venv/bin/python"
export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export PYTHONUNBUFFERED=1
