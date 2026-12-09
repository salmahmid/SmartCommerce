#!/usr/bin/env bash
# Read-only deployment preflight for SmartCommerce Compose.
# Does not start services, pull images, build, or create volumes.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT"

echo "== git branch =="
git branch --show-current 2>/dev/null || echo "(not a git checkout or git unavailable)"

echo "== storage =="
df -h /mnt/c 2>/dev/null || df -h /

echo "== docker versions =="
docker version --format 'Engine={{.Server.Version}} Client={{.Client.Version}}' 2>/dev/null || docker version
docker compose version

echo "== listening ports of interest (informational) =="
if command -v ss >/dev/null 2>&1; then
  ss -tlnH | grep -E ':(5432|5433|5434|9092|8083|8080|5000|8088|3000)\s' || echo "(none matched)"
else
  echo "ss unavailable"
fi

echo "== required files =="
required=(
  docker-compose.yml
  .env.example
  mlops/bi/init.sql
  mlops/infrastructure/postgres/init/00_roles_and_databases.sh
  mlops/infrastructure/scripts/validate_compose.sh
  mlops/infrastructure/scripts/init_jdbc_connector.sh
  reports/ops/pipeline_metrics.json
)
missing=0
for path in "${required[@]}"; do
  if [ -e "$path" ]; then
    echo "OK $path"
  else
    echo "MISSING $path"
    missing=1
  fi
done

echo "== .env must not exist in repo root for this check session =="
if [ -f .env ]; then
  echo "NOTE: .env present locally (should remain gitignored; do not commit)"
else
  echo "OK no root .env"
fi

echo "== static compose validation =="
bash mlops/infrastructure/scripts/validate_compose.sh

if [ "$missing" -ne 0 ]; then
  echo "preflight_deployment.sh FAILED (missing files)" >&2
  exit 1
fi

echo "preflight_deployment.sh completed (no runtime start)"
