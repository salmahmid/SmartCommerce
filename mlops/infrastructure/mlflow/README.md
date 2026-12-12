# MLflow Compose service

Status: **COLLECTIVE PIN 3.18.1** · **RUNTIME VALIDATED** (Amal, 2026-12-09) · UI `http://localhost:5000`

- Image variable: `MLFLOW_IMAGE` (default / approved: `smartcommerce-mlflow:3.18.1`)
- Base image: `ghcr.io/mlflow/mlflow:v3.18.1` (linux/amd64)
- Custom layer: `Dockerfile.mlflow` installs `psycopg[binary]==3.2.3` (required by SQLAlchemy 2.1 for `postgresql://`)
- Backend: PostgreSQL database `smartcommerce_mlflow` on the shared instance
- Artifacts: Docker volume `mlflow_artifacts` via `--serve-artifacts` / `--artifacts-destination /mlflow/artifacts` and default root `mlflow-artifacts:/`
- Host UI: `127.0.0.1:${MLFLOW_HOST_PORT:-5000}` (loopback only)
- In-network URI for Airflow tasks: `http://mlflow:5000`
- Host client URI: `http://127.0.0.1:5000` (`MLFLOW_TRACKING_URI`)
- Security: `MLFLOW_SERVER_ALLOWED_HOSTS` defaults to `localhost:*,127.0.0.1:*` (do not set `*` without approval)

## Start (targeted)

```bash
export MLFLOW_IMAGE=smartcommerce-mlflow:3.18.1   # if a stale shell export overrides .env
docker compose --profile mlops up -d \
  --no-deps --no-recreate --no-build --pull never mlflow
```

Build custom image first when the tag is absent:

```bash
docker build -f mlops/infrastructure/Dockerfile.mlflow \
  -t smartcommerce-mlflow:3.18.1 mlops/infrastructure
```

`MLFLOW_ALLOW_PIP_AT_START=true` remains an emergency bridge only (installs `psycopg[binary]==3.2.3` at start). Prefer the baked image.

Client scripts under `mlops/mlflow/` require `MLFLOW_TRACKING_URI` for live mode (no silent `./mlruns`).
