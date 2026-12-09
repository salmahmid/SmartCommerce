# MLflow Compose service

Status: **PROPOSED** image tag · **IMPLEMENTED** Compose service · **RUNTIME VALIDATION PENDING**

- Image variable: `MLFLOW_IMAGE` (default `ghcr.io/mlflow/mlflow:v2.16.2`)
- Backend: PostgreSQL database `smartcommerce_mlflow` on the shared instance
- Artifacts: Docker volume `mlflow_artifacts`
- Host UI: `127.0.0.1:${MLFLOW_HOST_PORT:-5000}`
- In-network URI for Airflow tasks: `http://mlflow:5000`

The official image does not always ship a PostgreSQL driver. The Compose command installs `psycopg2-binary` at container start. That install requires network at first start and is **RUNTIME VALIDATION PENDING**.

Client scripts under `mlops/mlflow/` keep requiring `MLFLOW_TRACKING_URI` for live mode (no silent `./mlruns`).
