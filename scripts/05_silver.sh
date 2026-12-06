#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$SMARTCOMMERCE_ROOT"
exec "$PYSPARK_PYTHON" -m data_engineering.silver.build_silver "$@"
