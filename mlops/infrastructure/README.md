# SmartCommerce infrastructure (Amal)

Status: **IMPLEMENTED** · **STATIC VALIDATED** · Compose services **RUNTIME VALIDATED** on Amal WSL · runtime image **BUILD PENDING** · Airflow runtime = host venv 3.4.1, not the Compose orchestration profile

This module owns the **root** Compose stack (`smartcommerce`), distinct from Salma’s isolated demo `smartcommerce-salma-stream`.

## Layout

| Path | Role |
| --- | --- |
| `../../docker-compose.yml` | Shared multi-profile Compose |
| `../../.env.example` | Required variables (placeholders only) |
| `versions.md` | Candidate / tested image pins |
| `Dockerfile.runtime` | Optional Airflow+Spark worker recipe (do not build yet) |
| `requirements-runtime.txt` | Extra pip pins for the runtime recipe |
| `postgres/init/` | First-boot roles, source `raw` table, BI schema apply |
| `scripts/validate_compose.sh` | Static Compose validation |
| `scripts/preflight_deployment.sh` | Read-only deployment checks |
| `scripts/start_smartcommerce.sh` | Hybrid start: bi / ml / streaming / orchestration / demo |
| `scripts/stop_smartcommerce.sh` | Hybrid stop without `compose down` |
| `scripts/airflow_local_start.sh` | Local Airflow 3.4.1 processes |
| `scripts/collector_local.sh` | Host streaming-health collector loop |
| `scripts/init_jdbc_connector.sh` | Idempotent JDBC connector upsert |
| `scripts/apply_bi_schema.sh` | Host-side BI schema re-apply (existing volumes) |
| `superset/` | Minimal config + bootstrap (no dashboards) |
| `grafana/provisioning/` | Minimal BI Postgres datasource (no dashboards) |
| `mlflow/` | Service notes |

## Profiles

| Profile | Services | Needs |
| --- | --- | --- |
| *(none / shared)* | `postgres` | Always started with any `up` that includes dependents |
| `streaming` | `kafka`, `kafka-connect`, `connect-init` | `postgres` |
| `orchestration` | `airflow-init`, `airflow-scheduler`, `airflow-webserver` | `postgres`; live MLflow needs `mlops` |
| `mlops` | `mlflow` | `postgres` |
| `bi` | `bi-schema-init`, `superset` | `postgres` |
| `monitoring` | `grafana` | `postgres` (BI DB) |

Documented combinations: see `docs/MLOPS_DEPLOYMENT.md`.

## Validation (allowed now)

```bash
bash mlops/infrastructure/scripts/validate_compose.sh
bash mlops/infrastructure/scripts/preflight_deployment.sh
```

## Daily start / stop

```bash
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo --plan-only
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode demo --plan-only
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode demo
```

Never `docker compose down -v`. The stop script uses `docker compose stop` and leaves volumes in place.
