-- PROPOSED panels for Amal.
-- Load reports/ops/pipeline_metrics.json into a table pipeline_metrics
-- with one row per generated_at. Do not store customer-level rows here.

-- Panel: layer volumes
SELECT generated_at,
       bronze_batch_rows,
       bronze_stream_rows,
       silver_rows,
       quarantine_rows,
       gold_fact_rows
FROM pipeline_metrics
ORDER BY generated_at;

-- Panel: lines visible to both Lambda paths
SELECT generated_at,
       rows_observed_on_both_paths
FROM pipeline_metrics
ORDER BY generated_at;

-- Panel: proposed business flags kept in Silver
SELECT generated_at,
       silver_rows_with_customer_id_missing,
       silver_cancellation_candidates
FROM pipeline_metrics
ORDER BY generated_at;

-- Alert proposal: quarantine growth
-- threshold is PROPOSED and not validated
SELECT generated_at, quarantine_rows
FROM pipeline_metrics
WHERE quarantine_rows > 0
ORDER BY generated_at DESC
LIMIT 1;
