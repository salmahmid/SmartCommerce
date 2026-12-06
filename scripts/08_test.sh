#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$SMARTCOMMERCE_ROOT"
exec "$PYSPARK_PYTHON" -m pytest "$@"
