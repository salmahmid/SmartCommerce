-- Dataset: sc_next_day_forecast
-- Source table: bi.next_day_forecast
-- Grain: one row per run_id (final selected model next-day forecast)
-- REQUIRED: filter exactly one run_id.
-- target_date is historical (Online Retail II calendar), not "today" / December 2026.
-- Values must come from the table, never from hard-coded dashboard constants.
SELECT
    run_id,
    model_name,
    target_date,
    prediction
FROM bi.next_day_forecast
WHERE run_id = '{{ run_id }}';
