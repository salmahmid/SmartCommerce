-- SmartCommerce BI restitution schema
-- Status: IMPLEMENTED — RUNTIME VALIDATION PENDING
-- Target: PostgreSQL 16
-- Idempotent: CREATE IF NOT EXISTS / CREATE OR REPLACE VIEW
-- No DROP, TRUNCATE, DELETE, or ALTER that destroys existing data.
-- No individual transactions and no customer identifiers in this database.
-- Business rules remain PROPOSED. signed_line_amount is not a validated net CA.

BEGIN;

CREATE SCHEMA IF NOT EXISTS bi;

-- ---------------------------------------------------------------------------
-- Cube KPI (Analytics Parquet cube/ + run_id for BI execution identity)
-- Consumers MUST filter a single run_id. Never sum across grouping_level.
-- Distinct invoice/customer counts are not always additive across groups.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bi.sales_cube (
    run_id TEXT NOT NULL,
    invoice_month DATE,
    country TEXT,
    line_category TEXT,
    grouping_level BIGINT NOT NULL,
    line_count BIGINT NOT NULL,
    invoice_count BIGINT NOT NULL,
    identified_customer_count BIGINT NOT NULL,
    signed_quantity BIGINT,
    signed_line_amount NUMERIC(28, 4),
    gross_sales_amount NUMERIC(28, 4),
    sales_invoice_count BIGINT NOT NULL,
    average_sales_invoice_amount NUMERIC(29, 4),
    CONSTRAINT sales_cube_grouping_level_check
        CHECK (grouping_level >= 0 AND grouping_level <= 7),
    CONSTRAINT sales_cube_grain_unique
        UNIQUE NULLS NOT DISTINCT (
            run_id,
            grouping_level,
            invoice_month,
            country,
            line_category
        )
);

COMMENT ON TABLE bi.sales_cube IS
    'Analytics cube restitution. Filter exactly one run_id. '
    'Do not aggregate across grouping_level values. '
    'signed_line_amount is PROPOSED and is not validated net revenue.';

-- ---------------------------------------------------------------------------
-- Benchmark test predictions (not the final re-trained model)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bi.ml_predictions (
    run_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    target_date DATE NOT NULL,
    actual DOUBLE PRECISION NOT NULL,
    prediction DOUBLE PRECISION,
    PRIMARY KEY (run_id, model_name, target_date)
);

COMMENT ON TABLE bi.ml_predictions IS
    'Benchmark test predictions per model. Not the final re-trained forecast model.';

-- ---------------------------------------------------------------------------
-- Final model next-day forecast
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS bi.next_day_forecast (
    run_id TEXT PRIMARY KEY,
    model_name TEXT NOT NULL,
    target_date DATE NOT NULL,
    prediction DOUBLE PRECISION NOT NULL
);

COMMENT ON TABLE bi.next_day_forecast IS
    'Next-day forecast from the final selected model for one Analytics run.';

-- ---------------------------------------------------------------------------
-- Pipeline aggregate metrics (compatible with Salma Grafana SQL)
-- Unqualified FROM pipeline_metrics resolves to public.pipeline_metrics.
-- Absent metrics remain NULL; never coerce NULL to zero.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.pipeline_metrics (
    generated_at TIMESTAMPTZ PRIMARY KEY,
    grain TEXT NOT NULL,
    bronze_batch_rows BIGINT,
    bronze_stream_rows BIGINT,
    silver_rows BIGINT,
    quarantine_rows BIGINT,
    gold_fact_rows BIGINT,
    rows_observed_on_both_paths BIGINT,
    silver_rows_with_customer_id_missing BIGINT,
    silver_cancellation_candidates BIGINT,
    CONSTRAINT pipeline_metrics_grain_check
        CHECK (grain = 'aggregate_counts_only')
);

COMMENT ON TABLE public.pipeline_metrics IS
    'Aggregate pipeline counts only. Compatible with data_engineering/ops/grafana/pipeline_metrics.sql. '
    'NULL means metric absent; do not replace with zero.';

-- ---------------------------------------------------------------------------
-- Superset views: one grouping_level each. Always filter a single run_id.
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW bi.sales_global AS
SELECT
    run_id,
    invoice_month,
    country,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_cube
WHERE grouping_level = 7;

COMMENT ON VIEW bi.sales_global IS
    'grouping_level = 7 (global total). Consumers MUST select a single run_id. '
    'Do not union/sum with other cube levels. Distinct counts are not always additive. '
    'signed_line_amount remains PROPOSED, not validated net CA.';

CREATE OR REPLACE VIEW bi.sales_monthly AS
SELECT
    run_id,
    invoice_month,
    country,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_cube
WHERE grouping_level = 3;

COMMENT ON VIEW bi.sales_monthly IS
    'grouping_level = 3 (month). Consumers MUST select a single run_id. '
    'Do not union/sum with other cube levels. Distinct counts are not always additive. '
    'signed_line_amount remains PROPOSED, not validated net CA.';

CREATE OR REPLACE VIEW bi.sales_by_country AS
SELECT
    run_id,
    invoice_month,
    country,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_cube
WHERE grouping_level = 5;

COMMENT ON VIEW bi.sales_by_country IS
    'grouping_level = 5 (country). Consumers MUST select a single run_id. '
    'Do not union/sum with other cube levels. Distinct counts are not always additive. '
    'signed_line_amount remains PROPOSED, not validated net CA.';

CREATE OR REPLACE VIEW bi.sales_by_category AS
SELECT
    run_id,
    invoice_month,
    country,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_cube
WHERE grouping_level = 6;

COMMENT ON VIEW bi.sales_by_category IS
    'grouping_level = 6 (line_category). Consumers MUST select a single run_id. '
    'Do not union/sum with other cube levels. Distinct counts are not always additive. '
    'signed_line_amount remains PROPOSED, not validated net CA.';

CREATE OR REPLACE VIEW bi.sales_month_country AS
SELECT
    run_id,
    invoice_month,
    country,
    line_category,
    grouping_level,
    line_count,
    invoice_count,
    identified_customer_count,
    signed_quantity,
    signed_line_amount,
    gross_sales_amount,
    sales_invoice_count,
    average_sales_invoice_amount
FROM bi.sales_cube
WHERE grouping_level = 1;

COMMENT ON VIEW bi.sales_month_country IS
    'grouping_level = 1 (month x country). Consumers MUST select a single run_id. '
    'Do not union/sum with other cube levels. Distinct counts are not always additive. '
    'signed_line_amount remains PROPOSED, not validated net CA.';

COMMIT;
