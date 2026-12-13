# SmartCommerce infrastructure versions

Status legend: **TESTED** (executed in this project) · **PROPOSED** (documented candidate, not collectively approved) · **BUILD PENDING** · **RUNTIME VALIDATION PENDING**

| Component | Image / pin | Status | Notes / sources |
| --- | --- | --- | --- |
| PostgreSQL | `postgres:16-alpine` · serveur observé **16.16** | TESTED (Salma + Amal Compose) | Ports hôte 5433/5434 sur 127.0.0.1 |
| Apache Kafka | `apache/kafka:3.9.1` | TESTED (Salma) | KRaft combined node |
| Kafka Connect | `smartcommerce-salma-connect:7.8.0` (base `confluentinc/cp-kafka-connect:7.8.0`) | TESTED (Salma arm64; amd64 in manifest) | JDBC `10.7.4`; driver `42.7.4` copied into image. Image may also contain older `postgresql-42.4.3.jar` from the base — do not alter Salma Dockerfile here |
| Airflow (WSL hybrid) | `apache-airflow==3.4.1` in `~/.venvs/smartcommerce-airflow` | COLLECTIVE PIN D-012 / RUNTIME VALIDATED (Amal 3.20) | Python 3.11.18. Providers postgres 7.1.2, standard 1.22.1, fab 3.12.0. Constraints `constraints-3.4.1/constraints-3.11.txt`. Local `apache/airflow:2.7.1` remains inventory only |
| Airflow Compose image | `apache/airflow:2.9.2-python3.11` | PROPOSED for other members | Not the runtime path validated on Amal 3.20 |
| Airflow+Spark runtime | build from `Dockerfile.runtime` | BUILD PENDING / PROPOSED | Not built; Spark stays in the project `.venv` on the WSL hybrid path |
| MLflow server | `smartcommerce-mlflow:3.18.1` (base `ghcr.io/mlflow/mlflow:v3.18.1`) | COLLECTIVE PIN 2026-12-09 / RUNTIME VALIDATED (Amal) | Replaces 2.16.2 (multiple advisories). Driver `psycopg[binary]==3.2.3` baked via `Dockerfile.mlflow` (SQLAlchemy 2.1 `postgresql://` → psycopg v3). Artifact proxy `--serve-artifacts` → volume `/mlflow/artifacts`. Not CVE-free by assertion — ongoing review required. Docs: [MLflow Docker](https://mlflow.org/docs/latest/docker/), [network security](https://mlflow.org/docs/latest/self-hosting/security/network/) |
| MLflow client | `mlflow-skinny==3.18.1` | COLLECTIVE PIN 2026-12-09 / RUNTIME VALIDATED (Amal) | Publish venv `/home/amald/.venvs/smartcommerce-mlops-publish` only; do not co-install full `mlflow` |
| Superset | `smartcommerce-superset:4.1.2` (base `apache/superset:4.1.2`) | COLLECTIVE PIN 2026-12-09 / RUNTIME VALIDATED (Amal) | Academic local demo (D-010). Driver `psycopg2-binary==2.9.9`. Residual CVEs may remain vs 5.x/6.x — not CVE-free |
| Grafana | `grafana/grafana:12.4.17` | COLLECTIVE PIN 2026-12-09 / RUNTIME VALIDATED (Amal) | Maintained 12.4 security line (D-011); replaces 11.2.0. Sources: [GitHub v12.4.17](https://github.com/grafana/grafana/releases/tag/v12.4.17), endoflife.date. Not CVE-free by assertion |
| psycopg (client) | `psycopg[binary]==3.2.3` | TESTED (Amal publish venv + MLflow image) | BI publishers + MLflow server driver; same pin in `requirements-runtime.txt` / `Dockerfile.mlflow` |
| PySpark / Delta / GX | `4.1.0` / `4.4.1` / `1.25.0` | TESTED | From `data_engineering/requirements-spark.txt` |

**MLflow 3.18.1** (D-009), **Superset 4.1.2** (D-010), **Grafana 12.4.17** (D-011) and **Airflow 3.4.1 WSL** (D-012) are collectively approved for Amal deployment. Compose interpolates versions via `.env` / `.env.example`. The Compose Airflow image pin is not the WSL runtime validated in 3.20.

## INT-11 — Security / support notes (étape 3.12)

| Topic | Finding | Status |
| --- | --- | --- |
| Python compatibility | Airflow 2.9.2 image is `python3.11`; host venv is 3.11.18 | STATIC ALIGNED |
| PostgreSQL support | Airflow 2.9 docs list PG 12–16; Compose uses 16-alpine | PROPOSED |
| AMD64 / ARM64 | Multi-arch manifests exist for base images; runtime image multi-arch **BUILD PENDING** | BUILD PENDING |
| API surface used | Airflow Params/BashOperator; MLflow tracking client APIs used in dry-run; Superset REST adapter **pending** confirmation on 4.0.2 | MIXED |
| Dependency risks | Airflow constraints vs Spark/GX/Delta in `Dockerfile.runtime` unresolved until build | BUILD PENDING |
| pip-at-start | Moved to opt-in flags + candidate Dockerfiles (`Dockerfile.mlflow`, `Dockerfile.superset`) | STATIC FIXED / BUILD PENDING |
| Security posture | No current CVE scan performed this session (no image pull / external scanner) | **NOT ASSERTED SECURE** |
| JDBC drivers in Connect | Salma image may contain both `postgresql-42.7.4` and older `42.4.3` from base — documented only; **do not modify Salma Dockerfile** | OBSERVED / OUT OF SCOPE |

Sources cited above were not re-downloaded in this offline session; treat URLs as references for collective review dated 2026-12-09.
