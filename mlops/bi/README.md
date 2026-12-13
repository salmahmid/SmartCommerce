# SmartCommerce BI publication (Amal)

Status:

- Schema SQL (`init.sql`): **TESTED** on PostgreSQL 16.16 `smartcommerce_bi`
- Publication scripts: **IMPLEMENTED**
- Unit tests / dry-run on historical artefacts: **UNIT TESTED**
- Live PostgreSQL insert: **TESTED** for `amal-historical-validation` and `amal-airflow-3-20-hist-live2` (1780 / 321 / 1). Kafka isolated DAG stayed dry-run.

## Architecture

```text
Soumia artefacts                  Salma metrics
data/tmp/<run>/{cube,ml}/   reports/ops/pipeline_metrics.json
        │                              │
        ▼                              ▼
mlops.bi.publish_to_postgres   mlops.monitoring.publish_metrics
        │                              │
        └──────────┬───────────────────┘
                   ▼
         PostgreSQL 16 BI database
         bi.sales_cube
         bi.ml_predictions
         bi.next_day_forecast
         public.pipeline_metrics  ← Grafana SQL of Salma
                   │
                   ▼
         Superset views in schema bi
         (filter exactly one run_id)
```

Spark and ML training stay upstream. These scripts only read Parquet/JSON and prepare SQL inserts.

## Environment variables (BI database only)

Distinct from Salma Kafka JDBC variables:

| Variable | Default | Required for real publish |
| --- | --- | --- |
| `SMARTCOMMERCE_BI_DB_HOST` | `localhost` | no |
| `SMARTCOMMERCE_BI_DB_PORT` | `5434` (proposed local port) | no |
| `SMARTCOMMERCE_BI_DB_NAME` | none | yes |
| `SMARTCOMMERCE_BI_DB_USER` | none | yes |
| `SMARTCOMMERCE_BI_DB_PASSWORD` | none | yes |

No password default. Logs never print the password or a secret URI.

## Dry-run commands

```bash
source .venv/bin/activate
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-17-openjdk-amd64}"

python -m mlops.bi.publish_to_postgres \
  --run-dir data/tmp/amal_run_5hSVrqrl \
  --run-id amal-historical-validation \
  --dry-run

python -m mlops.monitoring.publish_metrics \
  --input reports/ops/pipeline_metrics.json \
  --dry-run
```

Dry-run opens no network connection and does not require psycopg.

## Future real publication (not executed in this session)

1. Apply `mlops/bi/init.sql` on PostgreSQL 16.
2. Install proposed driver after collective validation: `psycopg` (v3).
3. Export BI env vars (port 5434 suggested locally; never reuse Salma 5433/5432 blindly).
4. Run the same CLIs **without** `--dry-run`.

## Proposed PostgreSQL dependency

`psycopg` v3 is **proposed**, not installed, and not pinned in repository requirements yet. Collective version validation is required before adding it.

## Idempotence

- Cube unique key: `(run_id, grouping_level, invoice_month, country, line_category)` with `NULLS NOT DISTINCT`.
- Predictions PK: `(run_id, model_name, target_date)`.
- Forecast PK: `run_id`.
- Metrics PK: `generated_at`.

Replay of an identical snapshot is a no-op. A same key with **different** values fails clearly. No `DROP` / `TRUNCATE` / global `DELETE`.

## Decimals and NULL

- Financial amounts stay `Decimal` (never bulk-cast to float).
- Metrics `NULL` means absent and is never coerced to zero.
- Baseline `prediction` may be null; regression models may be non-null.

## Aggregation levels and Superset

Never sum across `grouping_level`. Each Superset dataset/view targets one level. Consumers must select a single `run_id`. Distinct invoice/customer counts are not always additive. `signed_line_amount` remains **PROPOSED**, not validated net CA.

## Benchmark vs final model

- `bi.ml_predictions` ← benchmark test Parquet under `ml/test_predictions/`.
- `bi.next_day_forecast` ← `ml/metrics.json` fields `selected_by_validation_mae` + `next_day`.
- The 2011-12-09 forecast is historical Online Retail II context, not “today”.

## Monitoring limits

This path publishes **snapshots** already written by Salma (`pipeline_metrics.json`). It is not real-time streaming monitoring, Prometheus scraping, or alert delivery.

## Team boundaries

| Person | Contract consumed here |
| --- | --- |
| Soumia | `cube/`, `ml/test_predictions/`, `ml/metrics.json` |
| Salma | `reports/ops/pipeline_metrics.json`, Grafana SQL column names |
| Amal | schema, publishers, BI env vars, dry-run / future DB load |
