# SmartCommerce infrastructure versions

Status legend: **TESTED** (executed in this project) · **PROPOSED** (documented candidate, not collectively approved) · **BUILD PENDING** · **RUNTIME VALIDATION PENDING**

| Component | Image / pin | Status | Notes / sources |
| --- | --- | --- | --- |
| PostgreSQL | `postgres:16-alpine` | TESTED (Salma streaming stack) | AMD64+ARM64 manifests present |
| Apache Kafka | `apache/kafka:3.9.1` | TESTED (Salma) | KRaft combined node |
| Kafka Connect | `smartcommerce-salma-connect:7.8.0` (base `confluentinc/cp-kafka-connect:7.8.0`) | TESTED (Salma arm64; amd64 in manifest) | JDBC `10.7.4`; driver `42.7.4` copied into image. Image may also contain older `postgresql-42.4.3.jar` from the base — do not alter Salma Dockerfile here |
| Airflow (stock) | `apache/airflow:2.9.2-python3.11` | PROPOSED | Python 3.11; PG 12–16 supported per [Airflow 2.9.2 README](https://github.com/apache/airflow/tree/2.9.2); constraints [constraints-2.9.2/constraints-3.11.txt](https://raw.githubusercontent.com/apache/airflow/constraints-2.9.2/constraints-3.11.txt). Local `apache/airflow:2.7.1` is inventory only — not adopted |
| Airflow+Spark runtime | build from `Dockerfile.runtime` | BUILD PENDING / PROPOSED | Extends Airflow 2.9.2-python3.11 with JRE 17 + project Spark pins; not built in this session |
| MLflow | `ghcr.io/mlflow/mlflow:v2.16.2` | PROPOSED | Official GHCR tags `vX.Y.Z` per [MLflow Docker docs](https://mlflow.org/docs/latest/docker/) and release [2.16.2](https://mlflow.org/releases/2.16.2/) |
| Superset | `apache/superset:4.0.2` | PROPOSED | Hub tag `4.0.2` observed; lean image needs DB driver layered at runtime for Postgres metadata |
| Grafana | `grafana/grafana:11.2.0` | PROPOSED | Official OSS tag [11.2.0](https://github.com/grafana/grafana/releases/tag/v11.2.0) |
| psycopg (client) | `psycopg[binary]==3.2.3` | PROPOSED | For BI publishers / runtime image; not installed locally |
| PySpark / Delta / GX | `4.1.0` / `4.4.1` / `1.25.0` | TESTED | From `data_engineering/requirements-spark.txt` |

None of the PROPOSED rows are collectively approved. Compose interpolates versions via `.env.example` variables so pins can change without rewriting service definitions.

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
