# SmartCommerce Airflow e2e orchestration (Amal)

| Piece | Status |
| --- | --- |
| Plan builder + command builders | **IMPLEMENTED** |
| DAG file `dags/smartcommerce_e2e.py` | **IMPLEMENTED** · Airflow 3.4.1 imports |
| Unit tests / plan-only | **UNIT TESTED** / **PLAN VALIDATED** |
| Airflow DAG parsing in a scheduler | **RUNTIME VALIDATED** (Amal WSL, 28 tasks, no import errors) |
| Live DAG execution | **RUNTIME VALIDATED** for isolated historical live run `amal-airflow-3-20-hist-live2` |
| Kafka branch of the same DAG | **RUNTIME VALIDATED** for isolated dry-run `amal-airflow-3-20c-kafka-isolated2` |

## Architecture

```mermaid
flowchart TD
  preflight --> init_run_context
  init_run_context --> bronze_batch
  init_run_context --> select_ingestion_branch
  select_ingestion_branch -->|historical| historical_ingest_continue
  select_ingestion_branch -->|kafka| kafka_services_check
  kafka_services_check --> kafka_connector_check --> bronze_kafka
  bronze_batch --> ingest_join
  historical_ingest_continue --> ingest_join
  bronze_kafka --> ingest_join
  ingest_join --> silver --> gold --> validate_gold_interface
  validate_gold_interface --> analytics_kpis
  validate_gold_interface --> analytics_forecast
  gold --> collect_pipeline_metrics
  analytics_kpis --> publish_bi
  analytics_forecast --> publish_bi
  analytics_forecast --> publish_mlflow
  collect_pipeline_metrics --> publish_monitoring
  publish_bi --> validate_final_run
  publish_mlflow --> validate_final_run
  publish_monitoring --> validate_final_run
  validate_final_run --> release_run_lock
  validate_final_run --> pipeline_complete
```

### Terminal leaves (3.15.A)

| Task | Trigger rule | Role |
| --- | --- | --- |
| `release_run_lock` | `ALL_DONE` | Cleanup lock; may run after upstream failure |
| `pipeline_complete` | `ALL_SUCCESS` | Success gate leaf — prevents ALL_DONE cleanup from masking failures |

Both must remain **sibling leaves** (no `release_run_lock >> pipeline_complete`).  
`restore_bi_ui` is also a terminal leaf (`ALL_DONE`). Airflow 3 marks a DAG run successful from **leaf** states; `skipped` counts as success. `execution_join` (`NONE_FAILED`) prevents the skipped replay branch from cascading a skip onto `pipeline_complete`.

A first live attempt (`manual__2026-12-12T22:25:03.055169+00:00`) failed at `bronze_batch` because worker `JAVA_HOME` pointed at a missing generic JDK path, and Airflow still marked the DAG run **success** because `pipeline_complete` had already been skipped. That run is **not** a validated success. The corrected run is `amal-airflow-3-20-hist-live2`. Do not delete the incorrect historical run.

Triggerer is not started. The current DAG has no deferrable operators, so the unhealthy triggerer healthcheck is expected.

Kafka isolated dry-run `amal-airflow-3-20c-kafka-isolated2` succeeded after the first Kafka attempt `amal-airflow-3-20c-kafka-isolated` failed at `bronze_kafka` (Maven/Ivy `NoRouteToHostException` while resolving `spark-sql-kafka-0-10_2.13:4.1.0`). The retry used `mlops.orchestration.run_ingest_kafka_local` and local jars. Isolated paths: `data/tmp/airflow_runs/amal-airflow-3-20c-kafka-isolated2/delta` and `.../checkpoints/retail_kafka`. Checkpoint offsets `{"smartcommerce.transactions.raw":{"0":7}}`. Dry-run publications did not insert BI/MLflow/monitoring rows. Isolated counts are an integration scenario, not commercial historical results.

Logical plan tasks (without Airflow branch/join empties) are produced by:

```bash
python -m mlops.airflow.pipeline_plan \
  --mode historical \
  --publication-mode dry-run \
  --run-id amal-airflow-plan \
  --last-complete-date 2011-12-08
```

## Modes

| Dimension | Values | Notes |
| --- | --- | --- |
| Ingestion | `historical` / `kafka` | historical ≠ full Lambda proof |
| Publication | `dry-run` / `live` | dry-run still allows Spark tasks if the DAG runs |
| Plan-only | CLI above | no Spark, no network, no run dirs |

**Silver limitation:** `build_silver` reconciles existing `bronze/retail_stream` whenever present. Historical mode does **not** isolate/delete stream data (Salma contract untouched).

## Kafka integration

- Module: `data_engineering.streaming.ingest_kafka` with `trigger(availableNow=True)` (finite task).
- WSL DAG task: `mlops.orchestration.run_ingest_kafka_local` supplies already-cached Spark Kafka jars because Maven is unreachable on this host. Salma ingest logic is unchanged.
- Topic: `smartcommerce.transactions.raw`
- Canonical target/checkpoint: `data/delta/bronze/retail_stream`, `data/checkpoints/retail_kafka`
- Isolated DAG Kafka run uses `data/tmp/airflow_runs/<run_id>/delta/bronze/retail_stream` and `.../checkpoints/retail_kafka`
- Connector activation is an **external prerequisite**; preflight checks RUNNING via Connect HTTP.
- **Never** uses `scripts/09_lambda_demo.sh` (destructive demo volumes).
- File inbox (`03`/`04`) is not a silent Kafka substitute.

## Run ids and outputs

- Business id: sanitized `dag_run.run_id` or `params.business_run_id`
- Directory: `data/tmp/airflow_runs/<run_id>/{cube,ml,pipeline_metrics.json}`
- Same id passed to BI + MLflow
- **Retries = 0**: Analytics/ML use exclusive create (`exist_ok=False` / parquet path)
- `max_active_runs=1`, `max_active_tasks=1` (6.6 GiB RAM / single Spark)

## Worker environment

Worker must provide `JAVA_HOME` and `SMARTCOMMERCE_VENV` (container: `/opt/sc-runtime/.venv`). DAG tasks source `mlops/infrastructure/scripts/runtime_python.sh` (not `scripts/env.sh`) to avoid host `.venv` symlink pollution. Do not hard-code Salma macOS Temurin paths in shared config.

No Docker socket / privileged defaults.

## Live prerequisites

- `SMARTCOMMERCE_BI_DB_*` (no password default)
- `MLFLOW_TRACKING_URI` (no silent `./mlruns`)
- Proposed packages: `psycopg` v3, `mlflow` (versions collective)

## Targeted Airflow API

Airflow **3.4.1**: `airflow.sdk`, standard providers, `airflow db migrate`, `airflow api-server`. Trigger requires `logical_date`. Image `apache/airflow:2.7.1` on disk is inventory only.

Local commands:

```bash
bash mlops/infrastructure/scripts/airflow_local_start.sh
bash mlops/infrastructure/scripts/airflow_local_stop.sh
bash mlops/infrastructure/scripts/start_smartcommerce.sh --mode orchestration
bash mlops/infrastructure/scripts/stop_smartcommerce.sh --mode orchestration
```

Do not trigger a DAG from the start scripts. Demonstration reuses the retained runs listed above.

## Decision

D-012: Airflow 3.4.1 hybrid WSL. Compose orchestration profile remains for other members and is not the Amal 3.20 runtime.
