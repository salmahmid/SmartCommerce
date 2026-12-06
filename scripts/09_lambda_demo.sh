#!/usr/bin/env bash
# Isolated Kafka Connect demo. Stops and removes only the smartcommerce-salma-stream
# project. It does not stop foreign containers and it does not publish port 5432.
set -euo pipefail
source "$(dirname "$0")/env.sh"
cd "$SMARTCOMMERCE_ROOT"

export SMARTCOMMERCE_POSTGRES_HOST_PORT="${SMARTCOMMERCE_POSTGRES_HOST_PORT:-5433}"
export SMARTCOMMERCE_POSTGRES_USER="${SMARTCOMMERCE_POSTGRES_USER:-smartcommerce}"
export SMARTCOMMERCE_POSTGRES_PASSWORD="${SMARTCOMMERCE_POSTGRES_PASSWORD:-local-dev-only}"
export SMARTCOMMERCE_POSTGRES_DB="${SMARTCOMMERCE_POSTGRES_DB:-smartcommerce}"
export SMARTCOMMERCE_KAFKA_HOST_PORT="${SMARTCOMMERCE_KAFKA_HOST_PORT:-9092}"
export SMARTCOMMERCE_KAFKA_BOOTSTRAP="${SMARTCOMMERCE_KAFKA_BOOTSTRAP:-localhost:${SMARTCOMMERCE_KAFKA_HOST_PORT}}"
export SMARTCOMMERCE_CONNECT_HOST_PORT="${SMARTCOMMERCE_CONNECT_HOST_PORT:-8083}"
export SMARTCOMMERCE_CONNECT_URL="${SMARTCOMMERCE_CONNECT_URL:-http://localhost:${SMARTCOMMERCE_CONNECT_HOST_PORT}}"
export SMARTCOMMERCE_KAFKA_TOPIC="${SMARTCOMMERCE_KAFKA_TOPIC:-smartcommerce.transactions.raw}"
export SMARTCOMMERCE_RUN_KAFKA=1

if [[ "${SMARTCOMMERCE_POSTGRES_HOST_PORT}" == "5432" ]]; then
  echo "BLOCKED: host port 5432 is reserved by an existing Postgres. Use 5433." >&2
  exit 2
fi

COMPOSE=(
  docker compose
  -p smartcommerce-salma-stream
  -f "$SMARTCOMMERCE_ROOT/data_engineering/ops/local/docker-compose.yml"
)

if ! docker info >/dev/null 2>&1; then
  echo "BLOCKED: Docker Engine is not responding." >&2
  exit 2
fi

# Fresh volumes for this project only.
"${COMPOSE[@]}" down -v --remove-orphans

"$PYSPARK_PYTHON" - <<'PY'
import os
import socket
import sys

ports = [
    int(os.environ["SMARTCOMMERCE_POSTGRES_HOST_PORT"]),
    int(os.environ["SMARTCOMMERCE_KAFKA_HOST_PORT"]),
    int(os.environ["SMARTCOMMERCE_CONNECT_HOST_PORT"]),
]
busy = []
for port in ports:
    probe = socket.socket()
    probe.settimeout(0.4)
    try:
        if probe.connect_ex(("127.0.0.1", port)) == 0:
            busy.append(port)
    finally:
        probe.close()
if busy:
    sys.exit(
        "BLOCKED: host ports already in use: "
        + ", ".join(str(port) for port in busy)
        + ". This stack does not use 5432."
    )
PY

mkdir -p "$SMARTCOMMERCE_ROOT/data_engineering/ops/local/connect/lib"
JAR="$SMARTCOMMERCE_ROOT/data_engineering/ops/local/connect/lib/postgresql-42.7.4.jar"
if [[ ! -f "$JAR" ]]; then
  curl -fsSL -o "$JAR" \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar
fi

"${COMPOSE[@]}" up -d --build
exec "$PYSPARK_PYTHON" -m pytest tests/test_lambda_kafka.py -m kafka -q --tb=short
