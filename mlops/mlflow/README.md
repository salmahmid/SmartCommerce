# SmartCommerce MLflow tracking (Amal)

Status:

| Piece | Status |
| --- | --- |
| Manifest + CLI | **IMPLEMENTED** |
| Unit tests | **UNIT TESTED** |
| Historical artefact dry-run | **DRY-RUN VALIDATED** |
| Live MLflow server publish | **RUNTIME VALIDATED** (MLflow 3.18.1). Eight FINISHED runs: four `amal-historical-validation` + four `amal-airflow-3-20-hist-live2` |
| Model Registry / `mlflow.spark.log_model` | **not implemented** |

## Roles

- **Soumia** produces `ml/metrics.json`, benchmark prediction Parquet, and the final native Spark MLlib directory.
- **Amal** validates those artefacts and prepares / publishes MLflow experiment runs without retraining.

## Architecture

```text
data/tmp/<run>/ml/
  metrics.json
  test_predictions/{seasonal_lag_7,linear_regression,random_forest}/
  forecast_model/          # native Spark MLlib only when a regressor won
        │
        ▼
mlops.mlflow.tracking_manifest   (validate, fingerprint, 4 logical runs)
        │
        ├── --dry-run → stdout only (no mlflow import, no network, no mlruns/)
        └── real mode → external mlflow + MLFLOW_TRACKING_URI
```

Internal package: `mlops.mlflow`. External library: top-level `mlflow` (deferred import).

## Four logical runs

Correlated by tag `pipeline_run_id` (= CLI `--run-id`) and `manifest_fingerprint`.

1. `benchmark-seasonal-lag-7`
2. `benchmark-linear-regression`
3. `benchmark-random-forest`
4. `final-retrained-model`

No fifth parent run. Benchmark runs carry validation/test MAE, RMSE, R², WAPE. The final run does **not** reuse those benchmark scores; it records selection metadata, retrain scope, next-day prediction, and the native model path when present.

## Metrics units

- MAE / RMSE: GBP
- R²: unitless
- WAPE: **ratio** (not auto-converted to percent)

Null contract metrics are preserved (never coerced to zero).

## Parameters and tags

Verified from code / Spark metadata / metrics JSON only:

- Features from `analytics_ml.forecast.FEATURES` (10).
- Random Forest: `numTrees=30`, `maxDepth=5`, `seed=42`, `labelCol=actual` (code + Spark `paramMap`).
- Linear Regression: only `labelCol=actual` asserted from code.
- Seasonal lag: rule `prediction = lag_7` (no Spark model artefact).
- Tags include `project`, `dataset`, `pipeline_run_id`, `model_stage`, `business_rules_status=PROPOSED`, optional `git_commit`, `spark_version` (from Spark metadata when present), `delta_version=4.4.1` (project pin source).

## Artefacts

| Run | Artefacts |
| --- | --- |
| Benchmark | matching `test_predictions/<model>/` + `metrics.json` |
| Final (regressor) | `forecast_model/` + `metrics.json` |
| Final (baseline) | `metrics.json` only |

`log_artifacts` on a native Spark directory ≠ MLflow Model format and ≠ Model Registry.

## Idempotence and limits

- Search by `tags.pipeline_run_id` + `tags.logical_name`.
- Same fingerprint + same metrics → unchanged.
- Finished run with different fingerprint/metrics → conflict.
- Unfinished runs → conflict until resolved.
- **Not** a global atomic transaction across the four writes.
- Concurrent publishers are not locked.

## Environment

| Variable | Role |
| --- | --- |
| `MLFLOW_TRACKING_URI` | Required for real publish; no silent `./mlruns` default |

## Commands

Dry-run:

```bash
python -m mlops.mlflow.track_experiment \
  --run-dir data/tmp/amal_run_5hSVrqrl \
  --run-id amal-historical-validation \
  --experiment-name smartcommerce-sales-forecast \
  --dry-run
```

Real publish (validated on Amal machine):

```bash
export MLFLOW_TRACKING_URI="http://127.0.0.1:5000"
/home/amald/.venvs/smartcommerce-mlops-publish/bin/python -m mlops.mlflow.track_experiment \
  --run-dir data/tmp/amal_run_5hSVrqrl \
  --run-id amal-historical-validation \
  --experiment-name smartcommerce-sales-forecast
```

Experiment UI: `http://localhost:5000/#/experiments/1` (`smartcommerce-sales-forecast`).
Compare the three benchmark runs for MAE / RMSE / R² / WAPE; open `final-retrained-model` for the native Spark `forecast_model/` archive and next-day prediction (historical date 2011-12-09).

## Client dependency

Collective pin (2026-12-09): install **`mlflow-skinny==3.18.1`** in the publish venv
(`/home/amald/.venvs/smartcommerce-mlops-publish`), not the Spark `.venv`.
Server image: `smartcommerce-mlflow:3.18.1` (base `ghcr.io/mlflow/mlflow:v3.18.1`).

## Airflow (future)

A downstream task can call this CLI after `analytics_ml.forecast` completes, using the same `--run-id` as BI publication. Not implemented in this step.
