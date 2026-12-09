-- Dataset: sc_ml_predictions
-- Source table: bi.ml_predictions
-- Grain: one row per (run_id, model_name, target_date) — benchmark TEST predictions only
-- REQUIRED: filter exactly one run_id.
-- prediction may be NULL (baseline / missing). Do not treat NULL as zero.
-- Not the final re-trained model; see bi.next_day_forecast for the final next-day line.
SELECT
    run_id,
    model_name,
    target_date,
    actual,
    prediction,
    CASE
        WHEN prediction IS NULL THEN NULL
        ELSE ABS(prediction - actual)
    END AS absolute_error
FROM bi.ml_predictions
WHERE run_id = '{{ run_id }}';
