# SmartCommerce — Apache Superset BI (Amal)

Status:

- Dashboard specifications / SQL datasets: **IMPLEMENTED**
- Local artefact dry-run: **DRY-RUN VALIDATED** (when executed)
- Unit tests: **UNIT TESTED**
- REST bootstrap against `smartcommerce-superset:4.1.2`: **RUNTIME VALIDATED** (8 datasets, 18 charts, 2 dashboards; Amal 2026-12-09)
- Live PostgreSQL + rendered dashboards: **RUNTIME VALIDATED** on Superset 4.1.2 (Amal)

Superset pin: **4.1.2** (D-010), runtime on `127.0.0.1:8088`. Filter one `run_id` during demonstration.

## Architecture

```text
Soumia artefacts (cube/, ml/)
        │
        ▼
mlops.bi.publish_to_postgres  ──►  PostgreSQL bi.* (+ views)
        │
        ▼
mlops/superset datasets SQL  ──►  Superset virtual datasets (planned)
        │
        ▼
Internal manifests (dashboards/*.json) + REST adapter (bootstrap_dashboards)
```

Amal owns BI restitution and dashboards. Soumia owns cube/ML definitions. Salma owns Gold/pipeline metrics. This module does **not** change Soumia business rules.

## Dashboards

| ID | Title | Focus |
| --- | --- | --- |
| `sales_performance` | SmartCommerce — Sales Performance | Global KPIs + month/country/category views |
| `sales_forecasting` | SmartCommerce — Sales Forecasting | Benchmark test curves/metrics + final next-day row |

JSON under `dashboards/` is a **SmartCommerce internal manifest** (`smartcommerce_superset_manifest_v1`). It is **not** claimed to be Apache Superset’s native export/import bundle.

## KPI dictionary (global grain = grouping_level 7)

| KPI | Column | Additive? | Notes |
| --- | --- | --- | --- |
| Proposed gross sales (GBP) | `gross_sales_amount` | yes (within level) | Sale lines only |
| Sales invoices | `sales_invoice_count` | **no** | Distinct |
| Identified customers | `identified_customer_count` | **no** | Distinct |
| Average sales invoice | `average_sales_invoice_amount` | **no** | Do not average monthly averages |
| Total lines | `line_count` | yes | All categories |
| Signed amount (PROPOSED) | `signed_line_amount` | yes | **Not** validated net CA |
| Signed quantity | `signed_quantity` | yes | |

Never sum measures across `grouping_level` values. Never sum across multiple `run_id`.

## Cube levels used

| Level | Dataset | Dimensions present |
| ---: | --- | --- |
| 7 | `sc_sales_global` | none (NULLs) |
| 3 | `sc_sales_monthly` | `invoice_month` |
| 5 | `sc_sales_by_country` | `country` |
| 6 | `sc_sales_by_category` | `line_category` |
| 1 | `sc_sales_month_country` | `invoice_month`, `country` |

## Filters and limits

- Every dataset requires an explicit **`run_id`**.
- Country filters apply only to datasets that retain `country`.
- Category filters apply only to category datasets.
- Global KPI cards must **not** be presented as recomputed by month/country filters.
- Currency: GBP as produced by Soumia / Gold (`line_amount`).

## run_id selection

**Explicit only.** The BI schema has no `published_at` / completeness column, so “latest run” cannot be derived safely (alphabetical `max(run_id)` is forbidden).

Collective proposal (not applied):

```sql
-- PROPOSED — do not apply without team validation
CREATE TABLE IF NOT EXISTS bi.publication_registry (
    run_id TEXT PRIMARY KEY,
    published_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('complete', 'partial', 'failed')),
    source_run_dir TEXT
);
```

## Machine Learning dashboard rules

- Benchmark charts read `bi.ml_predictions` / recalculated SQL metrics.
- Final forecast reads **`bi.next_day_forecast` only** (not hard-coded constants).
- Historical `target_date` (e.g. 2011-12-09) must never be labelled as December 2026.
- Validation MAE / period bounds live in `metrics.json` and are **not** in PostgreSQL today.
- Proposed optional table for periods/validation metrics: document only until schema change approved.

WAPE is stored/calculated as a **ratio**; visualisations should format as percent.

## Automated creation strategy

1. Build internal manifests (`python -m mlops.superset.bootstrap_dashboards --dry-run --run-id …`).
2. Future deploy: REST API v1 login → CSRF → create/find database → virtual datasets → charts → dashboards.
3. Idempotence: look up by stable `SC::{chart_id}::` / dashboard title; **never delete**; never modify non-SmartCommerce dashboards.
4. Passwords only via environment variables — never in JSON/SQL.

Exact chart `params` / query_context for Superset 4.0.2 remain **PROPOSED** until a live import succeeds.

## Commands

### Dry-run (offline, required for this session)

```bash
source .venv/bin/activate
python -m mlops.superset.validate_dashboard \
  --run-dir data/tmp/amal_run_5hSVrqrl \
  --run-id amal-historical-validation \
  --dry-run

python -m mlops.superset.bootstrap_dashboards \
  --run-id amal-historical-validation \
  --dry-run
```

### Future deploy (do not run while storage-constrained / offline)

```bash
export SMARTCOMMERCE_SUPERSET_URL=http://127.0.0.1:8088
export SMARTCOMMERCE_SUPERSET_USERNAME=admin
export SMARTCOMMERCE_SUPERSET_PASSWORD=...   # local only
python -m mlops.superset.bootstrap_dashboards \
  --run-id amal-historical-validation \
  --deploy
```

## Proposed read-only PostgreSQL role (not applied / not runtime-tested)

Infrastructure currently grants `bi_writer` broad rights. For Superset, propose a dedicated reader:

```sql
-- PROPOSED — collective validation required; not executed in étape 3.9
CREATE ROLE bi_superset_reader LOGIN PASSWORD '...';
GRANT CONNECT ON DATABASE smartcommerce_bi TO bi_superset_reader;
GRANT USAGE ON SCHEMA bi TO bi_superset_reader;
GRANT SELECT ON
  bi.sales_cube,
  bi.sales_global,
  bi.sales_monthly,
  bi.sales_by_country,
  bi.sales_by_category,
  bi.sales_month_country,
  bi.ml_predictions,
  bi.next_day_forecast
TO bi_superset_reader;
-- Explicitly no access to public.raw / lakehouse / customer identifiers.
```

Do **not** declare this role as applied until tested in PostgreSQL.

## Security

- No secrets in datasets or manifests.
- No destructive SQL in dataset files.
- No Docker/Superset start in this module’s dry-run path.
- No individual customer identifiers in BI tables/views used here.

## Tests

```bash
python -m pytest tests/test_mlops_superset.py \
  tests/test_mlops_infrastructure.py \
  tests/test_mlops_orchestration.py \
  tests/test_mlops_publication.py \
  tests/test_mlops_tracking.py \
  -q --tb=short
```

## Runtime notes (Superset 4.1.2)

- Layout: every CHART must sit under a ROW (never as a direct GRID child), or the UI
  raises `TypeError: ... reading 'width'`.
- Associations ([apache/superset#32966](https://github.com/apache/superset/issues/32966)):
  `position_json` chart refs alone do **not** populate `dashboard_slices`. Bootstrap
  PUTs `json_metadata.positions` so `DashboardDAO.set_dash_metadata` links slices, then
  verifies `GET /api/v1/dashboard/{id}/charts`.
- Historical retail/ML data uses `time_range: No filter` so a relative “Last week”
  default (2026) does not blank 2009–2011 series.
- `sf_selected_model` uses `MAX(model_name)` (text); `SUM(text)` fails on PostgreSQL.

## Remaining runtime tests

- Amal: Ctrl+F5 on dashboards 2 and 3 in Chrome; confirm all 18 charts render
- Confirm filters do not break global KPI semantics in the UI
