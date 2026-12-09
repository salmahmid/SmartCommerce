# SmartCommerce infrastructure (Amal)

Status: **IMPLEMENTED** (files) · **STATIC VALIDATED** (`docker compose config`) · **BUILD PENDING** (runtime image) · **RUNTIME VALIDATION PENDING**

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

## Future start (do not run in storage-constrained sessions)

```bash
# Example only — requires a local .env that is never committed
docker compose --profile streaming up -d
docker compose --profile bi --profile monitoring up -d
docker compose --profile mlops up -d
docker compose --profile orchestration --profile mlops up -d
```

Non-destructive stop: `docker compose --profile <name> stop` or `down` **without** `-v`.
