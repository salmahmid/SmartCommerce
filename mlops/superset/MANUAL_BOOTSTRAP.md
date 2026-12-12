# Superset manual bootstrap (fallback)

Status: **RUNTIME VALIDATED** (Amal 2026-12-09) against Apache Superset **4.1.2** via
`python -m mlops.superset.bootstrap_dashboards --deploy` (D-010).

Use this UI procedure as fallback if REST deploy cannot run. Do not treat internal JSON under
`mlops/superset/dashboards/` as official Superset export packages.

## Prerequisites

1. Compose profile `bi` healthy (`postgres`, `bi-schema-init`, `superset`).
2. BI tables published for the chosen `run_id` (dry-run first offline).
3. Dedicated reader identity preferred: `bi_superset_reader` (proposed roles — collective validation).
   Until then, do **not** point Superset at `public.raw`.
4. `SUPERSET_SECRET_KEY` and admin credentials set via `.env` (never committed).

## Steps (UI)

1. Open `http://127.0.0.1:8088` and sign in as admin.
2. **Settings → Database connections → + Database**
   - Display name: `SmartCommerce BI`
   - SQLAlchemy URI: `postgresql+psycopg2://bi_superset_reader:<password>@postgres:5432/smartcommerce_bi`
   - Test connection; save.
3. For each dataset in `mlops/superset/datasets/*.sql` (or `DATASET_SPECS`):
   - **Data → Datasets → + Dataset**
   - Database: SmartCommerce BI
   - Schema: `bi`
   - Use **SQL Lab** virtual dataset with the exact SQL from the manifest
   - Preserve the `run_id` filter parameter / WHERE clause so only **one** run is selected
4. Create charts from `CHART_SPECS` (metrics and dimensions unchanged).
5. Assemble dashboards `sc-bi-overview` and `sc-ml-forecast` (titles in `DASHBOARD_SPECS`).
6. Add a dashboard native filter on `run_id` (single-value) so grain stays one run.

## Idempotence

- Prefer updating existing datasets/charts by name rather than duplicating.
- Never delete foreign dashboards.
- Re-run BI publish with a new `run_id` rather than overwriting historical artefacts.

## REST adapter status

`bootstrap_dashboards.py` remains **pending** until CSRF/login/dataset create routes are
confirmed against the candidate image. Dry-run mode never opens a network connection.
