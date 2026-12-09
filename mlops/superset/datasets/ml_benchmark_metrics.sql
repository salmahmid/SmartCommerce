-- Dataset: sc_ml_benchmark_metrics
-- Virtual SQL over bi.ml_predictions
-- Recalculates TEST-partition benchmark metrics with Soumia rules:
--   MAE  = avg(|prediction - actual|) over scored rows
--   RMSE = sqrt(avg((prediction - actual)^2))
--   R2   = 1 - mse / var_pop(actual); NULL if variance = 0
--   WAPE = sum(|error|) / sum(|actual|); NULL if denominator = 0
-- Rows with prediction IS NULL are excluded from scoring (Spark avg skips null errors).
-- Validation-partition metrics and train/val/test period bounds are NOT in PostgreSQL.
-- REQUIRED: filter exactly one run_id.
WITH scored AS (
    SELECT
        run_id,
        model_name,
        actual,
        prediction
    FROM bi.ml_predictions
    WHERE run_id = '{{ run_id }}'
      AND prediction IS NOT NULL
)
SELECT
    run_id,
    model_name,
    COUNT(*)::BIGINT AS scored_rows,
    AVG(ABS(prediction - actual)) AS mae,
    SQRT(AVG(POWER(prediction - actual, 2))) AS rmse,
    CASE
        WHEN VAR_POP(actual) = 0 THEN NULL
        ELSE 1 - (AVG(POWER(prediction - actual, 2)) / VAR_POP(actual))
    END AS r2,
    CASE
        WHEN SUM(ABS(actual)) = 0 THEN NULL
        ELSE SUM(ABS(prediction - actual)) / SUM(ABS(actual))
    END AS wape
FROM scored
GROUP BY run_id, model_name;
