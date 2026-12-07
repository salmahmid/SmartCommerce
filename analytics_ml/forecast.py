"""Compare three next-day forecasts with chronological evaluation."""

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import DataFrame, Window, functions as F

from analytics_ml.kpis import classified_lines, load_fact
from data_engineering.common.paths import GOLD_FACT
from data_engineering.common.spark_session import build_spark

FEATURES = (
    "lag_1", "lag_7", "lag_14", "lag_28", "prior_mean_7", "prior_mean_28",
    "day_of_week", "day_of_month", "month", "is_weekend",
)


def daily_sales(fact: DataFrame, last_complete_date: date | None = None) -> DataFrame:
    lines = classified_lines(fact).withColumn("target_date", F.to_date("invoice_date"))
    if last_complete_date is not None:
        lines = lines.filter(F.col("target_date") <= F.lit(last_complete_date))
    totals = lines.groupBy("target_date").agg(
        F.sum(F.when(F.col("line_category") == "sale", F.col("line_amount")).otherwise(0))
        .cast("double").alias("actual")
    )
    calendar = totals.agg(
        F.min("target_date").alias("start_date"), F.max("target_date").alias("end_date")
    ).select(F.explode(F.sequence("start_date", "end_date")).alias("target_date"))
    return calendar.join(totals, "target_date", "left").fillna({"actual": 0.0})


def forecast_features(daily: DataFrame) -> DataFrame:
    by_date = Window.orderBy("target_date")
    return daily.select(
        "target_date",
        "actual",
        F.lag("actual", 1).over(by_date).alias("lag_1"),
        F.lag("actual", 7).over(by_date).alias("lag_7"),
        F.lag("actual", 14).over(by_date).alias("lag_14"),
        F.lag("actual", 28).over(by_date).alias("lag_28"),
        F.avg("actual").over(by_date.rowsBetween(-7, -1)).alias("prior_mean_7"),
        F.avg("actual").over(by_date.rowsBetween(-28, -1)).alias("prior_mean_28"),
        F.dayofweek("target_date").alias("day_of_week"),
        F.dayofmonth("target_date").alias("day_of_month"),
        F.month("target_date").alias("month"),
        F.dayofweek("target_date").isin(1, 7).cast("int").alias("is_weekend"),
    ).filter(F.col("lag_28").isNotNull())


def metrics(predictions: DataFrame) -> dict:
    errors = predictions.select("actual", F.col("prediction") - F.col("actual")).toDF(
        "actual", "error"
    )
    values = errors.agg(
        F.avg(F.abs("error")).alias("mae"),
        F.avg(F.col("error") ** 2).alias("mse"),
        F.var_pop("actual").alias("variance"),
        F.sum(F.abs("error")).alias("absolute_error"),
        F.sum(F.abs("actual")).alias("absolute_actual"),
    ).first()
    return {
        "MAE": values.mae,
        "RMSE": values.mse**0.5,
        "R2": 1 - values.mse / values.variance if values.variance else None,
        "WAPE": values.absolute_error / values.absolute_actual if values.absolute_actual else None,
    }


def evaluate(daily: DataFrame, output: Path | None = None) -> dict:
    indexed = VectorAssembler(inputCols=list(FEATURES), outputCol="features").transform(
        forecast_features(daily)
    ).withColumn("position", F.row_number().over(Window.orderBy("target_date"))).cache()

    try:
        size = indexed.count()
        train_end, validation_end = size * 70 // 100, size * 85 // 100
        if min(train_end, validation_end - train_end, size - validation_end) < 2:
            raise ValueError("Historique insuffisant pour les trois périodes")
        splits = {
            "train": indexed.filter(F.col("position") <= train_end),
            "validation": indexed.filter(F.col("position").between(train_end + 1, validation_end)),
            "test": indexed.filter(F.col("position") > validation_end),
        }
        bounds = {
            name: frame.agg(
                F.count("*").alias("rows"),
                F.min("target_date").alias("first_date"),
                F.max("target_date").alias("last_date"),
            ).first().asDict()
            for name, frame in splits.items()
        }
        estimators = {
            "linear_regression": LinearRegression(labelCol="actual"),
            "random_forest": RandomForestRegressor(
                labelCol="actual", numTrees=30, maxDepth=5, seed=42,
            ),
        }
        models = {name: estimator.fit(splits["train"]) for name, estimator in estimators.items()}

        def predictions(frame: DataFrame) -> dict[str, DataFrame]:
            return {
                "seasonal_lag_7": frame.withColumn("prediction", F.col("lag_7")),
                **{name: model.transform(frame) for name, model in models.items()},
            }

        validation = {
            name: metrics(frame) for name, frame in predictions(splits["validation"]).items()
        }
        selected = min(validation, key=lambda name: validation[name]["MAE"])
        test = predictions(splits["test"])
        test_metrics = {name: metrics(frame) for name, frame in test.items()}

        next_day = daily.agg(F.date_add(F.max("target_date"), 1).alias("target_date"))
        next_day = next_day.withColumn("actual", F.lit(None).cast("double"))
        next_features = forecast_features(daily.unionByName(next_day)).filter("actual IS NULL")
        next_features = VectorAssembler(inputCols=list(FEATURES), outputCol="features").transform(
            next_features
        )
        if selected == "seasonal_lag_7":
            model = None
            next_prediction = next_features.withColumn("prediction", F.col("lag_7"))
        else:
            model = estimators[selected].fit(indexed)
            next_prediction = model.transform(next_features)
        forecast = next_prediction.select("target_date", "prediction").first().asDict()

        result = {
            "periods": bounds,
            "selected_by_validation_mae": selected,
            "validation": validation,
            "test": test_metrics,
            "next_day": forecast,
        }
        if output is not None:
            output.mkdir(parents=True, exist_ok=False)
            for name, frame in test.items():
                frame.select("target_date", "actual", "prediction").write.parquet(
                    str(output / "test_predictions" / name)
                )
            if model is not None:
                model.save(str(output / "forecast_model"))
            (output / "metrics.json").write_text(
                json.dumps(result, default=str, indent=2, allow_nan=False) + "\n",
                encoding="utf-8",
            )
        return result
    finally:
        indexed.unpersist()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold", type=Path, default=GOLD_FACT)
    parser.add_argument("--last-complete-date", type=date.fromisoformat)
    parser.add_argument("--output", type=Path, help="Nouveau répertoire des artefacts ML")
    args = parser.parse_args()
    spark = build_spark("smartcommerce-forecast")
    try:
        result = evaluate(
            daily_sales(load_fact(spark, args.gold), args.last_complete_date),
            args.output,
        )
        print(json.dumps(result, default=str, indent=2, allow_nan=False))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()