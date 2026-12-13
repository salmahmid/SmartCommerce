# SmartCommerce — MLOps deployment guide

**Status:** IMPLEMENTED · MLflow 3.18.1 / Superset 4.1.2 / Grafana 12.4.17 RUNTIME VALIDATED · Airflow **3.4.1 hybrid WSL** RUNTIME VALIDATED for historical live DAG and Kafka isolated dry-run DAG (D-012) · Compose Airflow profile **not** the validated runtime path · scripts `start_smartcommerce.sh` / `stop_smartcommerce.sh` (étape 3.21)
**Étape 3.14:** FIX-01 runtime Python isolation (no host `.venv` symlink); FIX-02 DAG-scoped persist lock; FIX-03 collector modes; FIX-04 Grafana 60s refresh.
**Étape 3.18.B:** Collective pin MLflow server + `mlflow-skinny` **3.18.1**; custom image `smartcommerce-mlflow:3.18.1` with `psycopg[binary]==3.2.3`; artifact proxy enabled; four historical runs published.

This document describes the **shared** root stack (`name: smartcommerce`). It does **not** replace Salma’s isolated Compose under `data_engineering/ops/local/` (`smartcommerce-salma-stream`).

---

## 1. Architecture

```text
                    ┌─────────────────────────────────────────┐
                    │         network: smartcommerce_net       │
  Host loopback     │                                         │
  127.0.0.1:…  ───► │  postgres (multi-DB) ◄── all profiles   │
                    │       │                                 │
                    │       ├── kafka / kafka-connect [streaming]
                    │       ├── airflow-* [orchestration]     │
                    │       ├── mlflow [mlops]                │
                    │       ├── bi-schema-init / superset [bi]│
                    │       └── grafana [monitoring]          │
                    └─────────────────────────────────────────┘
 Lakehouse paths stay on the host project tree (Delta / checkpoints / artefacts).
```

### PostgreSQL strategy (retained)

**Strategy B — one PostgreSQL 16 instance, multiple databases and roles.**

Justification: three team machines with limited RAM; Airbyte-class second instances are too heavy. Logical isolation via databases/users:

| Database | Role | Purpose |
| --- | --- | --- |
| `smartcommerce` | `smartcommerce` | Kafka JDBC source (`raw`) |
| `smartcommerce_bi` | `bi_writer` | BI restitution (`mlops/bi/init.sql`) |
| `smartcommerce_airflow` | `airflow` | Airflow metadata |
| `smartcommerce_mlflow` | `mlflow` | MLflow backend store |
| `smartcommerce_superset` | `superset` | Superset metadata |

Host ports `5433` (general) and `5434` (BI tools expecting the BI default) both map to the same instance. Metadata DBs are **not** published separately.

Init scripts under `/docker-entrypoint-initdb.d/` run **only** on an empty data volume. For existing volumes, use `mlops/infrastructure/scripts/apply_bi_schema.sh` or the `bi-schema-init` oneshot (idempotent `CREATE IF NOT EXISTS`).

---

## 2. Services table

| Service | Profile | Image (default) | Host port | Status |
| --- | --- | --- | --- | --- |
| `postgres` | shared | `postgres:16-alpine` | 5433 + 5434 | TESTED pin (Salma) |
| `kafka` | streaming | `apache/kafka:3.9.1` | 9092 | TESTED pin |
| `kafka-connect` | streaming | `smartcommerce-salma-connect:7.8.0` | 8083 | TESTED pin (image-only, no rebuild) |
| `connect-init` | streaming | same Connect image | — | IMPLEMENTED script |
| `airflow-init` | orchestration | `apache/airflow:2.9.2-python3.11` | — | PROPOSED |
| `airflow-scheduler` | orchestration | same | — | PROPOSED |
| `airflow-webserver` | orchestration | same | 8080 | PROPOSED |
| `mlflow` | mlops | `smartcommerce-mlflow:3.18.1` (base `v3.18.1`) | 5000 | COLLECTIVE PIN 2026-12-09 |
| `bi-schema-init` | bi | `postgres:16-alpine` | — | IMPLEMENTED |
| `monitoring-schema-init` | bi, monitoring, collector | `postgres:16-alpine` | — | IMPLEMENTED (SQL apply pending collective) |
| `proposed-roles-init` | governance-roles | `postgres:16-alpine` | — | PROPOSED (gated) |
| `streaming-health-collector` | collector | `smartcommerce-collector:3.11` | — | BUILD PENDING |
| `superset` | bi | `smartcommerce-superset:4.1.2` | 8088 | COLLECTIVE PIN / RUNTIME (D-010) |
| `grafana` | monitoring | `grafana/grafana:12.4.17` | 3000 | COLLECTIVE PIN / RUNTIME (D-011) |

See `mlops/infrastructure/versions.md` for sources. **MLflow 3.18.1 is collectively approved (D-009).** Other PROPOSED tags (Airflow/Superset/Grafana) are not.

Coexistence note: Salma’s Connect image may contain both `postgresql-42.4.3.jar` (base) and `postgresql-42.7.4.jar` (added). Dockerfile left untouched.

---

## 3. Profiles and supported combinations

| Scenario | Profiles | Notes |
| --- | --- | --- |
| 1. Dev without services | none | Use host `.venv` + dry-run publishers |
| 2. Streaming only | `streaming` | Starts `postgres` + Kafka stack |
| 3. BI + monitoring | `bi` `monitoring` | Superset + Grafana + BI schema |
| 4. MLflow only | `mlops` | Tracking server + PG backend |
| 5. Orchestration | `orchestration` | Web/scheduler; Spark needs topology below |
| 5b. Orchestration + live MLflow | `orchestration` `mlops` | Required for live tracking DNS `mlflow` |
| 6. Full demo | all profiles | Needs a machine with enough RAM — **not** Amal’s ~6.6 GiB WSL alone |

Inter-profile rules:

- Profiled services never depend on another profiled service that can be omitted **except** documented combos (`orchestration`+`mlops` for live MLflow).
- `postgres` has no profile so dependents always resolve.
- `monitoring` does not require the `bi` profile process, but needs BI DB/schema present (first-boot init or `bi-schema-init`).

---

## 4. Ports

All published ports bind to `127.0.0.1` by default (`HOST_BIND`).

| Service | Internal | Host (default) |
| --- | ---: | ---: |
| Postgres | 5432 | 5433 and 5434 |
| Kafka PLAINTEXT (Docker DNS) | 29092 | — |
| Kafka PLAINTEXT_HOST | 9092 | 9092 |
| Kafka controller | 29093 | — |
| Kafka Connect | 8083 | 8083 |
| Airflow web | 8080 | 8080 |
| MLflow | 5000 | 5000 |
| Superset | 8088 | 8088 |
| Grafana | 3000 | 3000 |

**Never** publish host `5432` (reserved for other projects).

Future LAN access for the team must be designed separately (TLS, auth, no raw admin UIs on the internet).

---

## 5. Mandatory environment variables

Copy `.env.example` → `.env` locally (gitignored). Never commit secrets.

Required at Compose interpolation time (non-exhaustive):

- `POSTGRES_PASSWORD`, `POSTGRES_BI_PASSWORD`, `POSTGRES_AIRFLOW_PASSWORD`, `POSTGRES_MLFLOW_PASSWORD`, `POSTGRES_SUPERSET_PASSWORD`
- `CONNECT_JDBC_PASSWORD`
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN`, `AIRFLOW__CORE__FERNET_KEY`, `AIRFLOW__WEBSERVER__SECRET_KEY`, `AIRFLOW_ADMIN_PASSWORD`
- `MLFLOW_BACKEND_STORE_URI`
- `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`, `SQLALCHEMY_DATABASE_URI`
- `GF_SECURITY_ADMIN_PASSWORD`

BI publishers (`mlops/bi/db.py`) expect exactly:

- `SMARTCOMMERCE_BI_DB_HOST` (default `localhost`)
- `SMARTCOMMERCE_BI_DB_PORT` (default `5434`)
- `SMARTCOMMERCE_BI_DB_NAME` / `_USER` / `_PASSWORD` (required, no password default)

MLflow clients require `MLFLOW_TRACKING_URI` for live mode.

---

## 6. Airflow / Spark topology

**Validated on Amal (D-012, 2026-12-12):** host WSL Airflow 3.4.1 + existing Compose services. Do not treat the Compose `orchestration` profile as the runtime topology used for the 3.20 demonstration.

Start / stop (local PIDs only):

```bash
export SMARTCOMMERCE_ROOT=/path/to/SmartCommerce
bash mlops/infrastructure/scripts/airflow_local_start.sh
bash mlops/infrastructure/scripts/airflow_local_stop.sh
```

UI: `http://127.0.0.1:8080` (authentication required). `AIRFLOW_HOME` and generated secrets stay outside the repository.

The Compose Airflow services remain available for other members; they were not started for this WSL run.

### Historical proposal retained for other machines

`scripts/env.sh` forces:

- `PYSPARK_PYTHON=$SMARTCOMMERCE_ROOT/.venv/bin/python`
- default `JAVA_HOME` to a macOS Temurin path if unset

**Do not mount Amal’s host `.venv` into a stock Airflow container.**

Retained proposal (hybrid, reproducible):

1. **Preferred on limited RAM (Amal):** run Spark/Analytics on the host `.venv` + Java 17; use Compose for Postgres/Kafka/MLflow/BI/Grafana; run Airflow **on the host** *or* use Compose Airflow only for UI/metadata with tasks that still need a compatible worker.
2. **Reproducible container path:** build `mlops/infrastructure/Dockerfile.runtime` (Python 3.11, JRE 17, project Spark pins, venv at `/opt/smartcommerce/.venv`) and set `AIRFLOW_IMAGE` to that tag. **BUILD PENDING.**
3. Remote executors: out of scope (would need secure worker auth; no Docker socket / privileged).

Interface adaptation **proposed** (not applied to Salma scripts): allow `JAVA_HOME` / `PYSPARK_PYTHON` overrides already partially present; ensure Linux default `JAVA_HOME` when unset instead of macOS Temurin — requires collective edit of `scripts/env.sh`.

---

## 7. Kafka

- KRaft combined node (same pattern as Salma).
- Internal bootstrap: `kafka:29092`
- Host bootstrap: `localhost:9092`
- Topic: `smartcommerce.transactions.raw`
- Connector name: `smartcommerce-transactions-raw` (matches DAG preflight)
- Heaps: default `-Xms256m -Xmx512m` (aligned with tested order of magnitude)
- `connect-init` upserts config with password from env; waits until connector **and** tasks are `RUNNING`
- Do **not** use `scripts/09_lambda_demo.sh` or `down -v` for main infra lifecycle

---

## 8. Persistence

| Volume | Purpose |
| --- | --- |
| `postgres_data` | All logical databases |
| `kafka_data` | KRaft logs |
| `airflow_logs` | Airflow logs |
| `mlflow_artifacts` | Tracking artefacts |
| `superset_home` | Superset home |
| `grafana_data` | Grafana state |

Delta lakehouse, checkpoints, and `data/tmp/` stay on the host project paths (mounted into Airflow as `/opt/smartcommerce`). `reports/ops/pipeline_metrics.json` is additionally bind-mounted **read-only** into Airflow containers.

---

## 9. Healthchecks and readiness

| Service | Check | Meaning |
| --- | --- | --- |
| postgres | `pg_isready` | Accepting connections |
| kafka | `kafka-broker-api-versions` | Broker API up |
| kafka-connect | HTTP `/` | REST up (connector RUNNING checked by `connect-init`) |
| airflow-* | jobs check / `/health` | Process ready |
| mlflow | `/health` via Python urllib | Server up |
| grafana | `/api/health` | Server up |
| superset | `/health` | Server up |

One-shot inits (`airflow-init`, `connect-init`, `bi-schema-init`) must `service_completed_successfully` before dependents that need them.

---

## 10. Security

- No `privileged: true`
- No Docker socket mounts
- Loopback port binds by default
- Secrets only via env / local `.env` (gitignored); examples use `CHANGE_ME_*`
- Healthchecks must not echo passwords
- Admin UIs are not Internet-facing by default

---

## 11. RAM / storage (estimates only)

Observed WSL context: on the order of **~6.6 GiB RAM** available to Docker — **not** enough for a full simultaneous stack.

| Bundle | Rough RAM order (estimate) |
| --- | --- |
| Postgres alone | ~256–512 MiB |
| Streaming (PG+Kafka+Connect) | ~1.5–2.5 GiB |
| MLflow + PG | ~0.7–1.2 GiB |
| Airflow web+scheduler+PG | ~1.5–2.5 GiB |
| Superset + Grafana | ~1–2 GiB |
| Runtime image build cache | multi-GB disk — **avoid on 20 GiB free Windows** |

Services can be `stop`ped without deleting volumes. Full demo belongs on a larger machine (e.g. Soumia) after collective approval.

---

## 12. Static validation commands

```bash
bash mlops/infrastructure/scripts/validate_compose.sh
bash mlops/infrastructure/scripts/preflight_deployment.sh
python -m pytest tests/test_mlops_infrastructure.py -q --tb=short
```

`docker compose config` success ≠ images present ≠ services work.

---

## 13. Start / stop (hybrid WSL)

```bash
cd /home/amald/projects/SmartCommerce
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode bi
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode ml
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode streaming
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode orchestration
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode demo
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode demo
```

Ces scripts réutilisent les conteneurs existants, n'exécutent ni pull ni build, ne déclenchent aucun DAG et n'utilisent pas `docker compose down`.

---

## 14. Recovery after failure

1. Inspect `docker compose ps` / logs for the failing service.
2. Fix env / port conflicts without pruning unrelated Docker data.
3. Re-run oneshot inits if needed (`bi-schema-init`, `connect-init`).
4. For BI on an old volume: `apply_bi_schema.sh`.
5. Do not delete `data/delta`, `data/tmp`, or `reports/ops/pipeline_metrics.json`.

---

## 15. Runtime tests still required

- Postgres multi-DB init on fresh volume — **partially done** (Amal hybrid: Postgres healthy; BI + MLflow DBs in use)
- JDBC connector RUNNING + row flow
- Airflow DAG parse + one dry-run path
- MLflow tracking live — **done** (Amal 2026-12-09: experiment `smartcommerce-sales-forecast`, four runs, idempotence + restart persistence)
- Superset DB upgrade + login
- Grafana datasource query
- AMD64 (Amal/Soumia) and ARM64 (Salma) smoke

### MLflow start (validated)

```bash
export MLFLOW_IMAGE=smartcommerce-mlflow:3.18.1
docker compose --profile mlops up -d \
  --no-deps --no-recreate --no-build --pull never mlflow
export MLFLOW_TRACKING_URI=http://127.0.0.1:5000
# client: mlflow-skinny==3.18.1 in smartcommerce-mlops-publish venv
```

UI: `http://localhost:5000` (loopback). Observed RAM on Amal WSL: MLflow ~2.4–2.5 GiB after schema init — plan headroom before starting other heavy services.

---

## 16. Known limits

- Runtime Airflow validé : **3.4.1 WSL**, pas l'image Compose historique
- Runtime Spark image not built ; collector Compose image not built
- Historical non-isolated mode does **not** isolate existing `bronze/retail_stream` from Silver ; les DAG de référence ont utilisé `execution_mode=isolated`
- Full stack concurrency on Amal WSL: possible en réutilisant les services déjà sains, sans claim de marge RAM large
- Kafka DAG de référence : dry-run, pas une publication live
- MLflow / Grafana / Superset images are **not** asserted CVE-free
