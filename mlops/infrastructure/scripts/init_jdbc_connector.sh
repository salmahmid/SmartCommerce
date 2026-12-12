#!/usr/bin/env bash
# Idempotent JDBC Source connector registration for the root Compose stack.
# Does not invoke the lambda demo script. Does not delete named volumes.
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://kafka-connect:8083}"
CONNECTOR_NAME="${CONNECT_CONNECTOR_NAME:-smartcommerce-transactions-raw}"
TEMPLATE="${CONNECTOR_TEMPLATE:-/templates/jdbc_source.connector.template.json}"
MAX_ATTEMPTS="${CONNECT_INIT_MAX_ATTEMPTS:-60}"
SLEEP_SECONDS="${CONNECT_INIT_SLEEP_SECONDS:-5}"

: "${CONNECT_JDBC_CONNECTION_URL:?CONNECT_JDBC_CONNECTION_URL is required}"
: "${CONNECT_JDBC_USER:?CONNECT_JDBC_USER is required}"
: "${CONNECT_JDBC_PASSWORD:?CONNECT_JDBC_PASSWORD is required}"

if [ ! -f "$TEMPLATE" ]; then
  echo "ERROR: connector template missing: $TEMPLATE" >&2
  exit 1
fi

echo "Waiting for Kafka Connect at ${CONNECT_URL}"
attempt=1
while [ "$attempt" -le "$MAX_ATTEMPTS" ]; do
  if curl -sf "${CONNECT_URL}/" >/dev/null; then
    break
  fi
  if [ "$attempt" -eq "$MAX_ATTEMPTS" ]; then
    echo "ERROR: Kafka Connect not ready after ${MAX_ATTEMPTS} attempts" >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep "$SLEEP_SECONDS"
done

# Build payload without writing the password into a versioned file.
payload="$(
  python3 - <<'PY' "$TEMPLATE" "$CONNECTOR_NAME" \
    "$CONNECT_JDBC_CONNECTION_URL" "$CONNECT_JDBC_USER" "$CONNECT_JDBC_PASSWORD"
import json, sys
template_path, name, url, user, password = sys.argv[1:6]
with open(template_path, encoding="utf-8") as fh:
    doc = json.load(fh)
doc["name"] = name
cfg = doc["config"]
cfg["connection.url"] = url
cfg["connection.user"] = user
cfg["connection.password"] = password
# PUT /connectors/{name}/config expects a flat config map of strings, not {name, config}.
print(json.dumps(cfg))
PY
)"

status_code="$(
  curl -s -o /tmp/connect_put_body.json -w '%{http_code}' \
    -X PUT \
    -H 'Content-Type: application/json' \
    --data "$payload" \
    "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config"
)"

if [ "$status_code" != "200" ] && [ "$status_code" != "201" ]; then
  echo "ERROR: connector upsert HTTP ${status_code}" >&2
  # Do not dump body (may echo config). Show length only.
  echo "ERROR: response bytes=$(wc -c </tmp/connect_put_body.json)" >&2
  exit 1
fi

echo "Waiting for connector ${CONNECTOR_NAME} and tasks RUNNING"
attempt=1
while [ "$attempt" -le "$MAX_ATTEMPTS" ]; do
  status_json="$(curl -sf "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status")"
  connector_state="$(printf '%s' "$status_json" | python3 -c 'import json,sys; print(json.load(sys.stdin)["connector"]["state"])')"
  tasks_ok="$(
    printf '%s' "$status_json" | python3 -c '
import json,sys
doc=json.load(sys.stdin)
tasks=doc.get("tasks") or []
print("yes" if tasks and all(t.get("state")=="RUNNING" for t in tasks) else "no")
'
  )"
  if [ "$connector_state" = "RUNNING" ] && [ "$tasks_ok" = "yes" ]; then
    echo "Connector ${CONNECTOR_NAME}: connector=RUNNING tasks=RUNNING"
    exit 0
  fi
  attempt=$((attempt + 1))
  sleep "$SLEEP_SECONDS"
done

echo "ERROR: connector did not reach RUNNING/RUNNING within timeout" >&2
exit 1
