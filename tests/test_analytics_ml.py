from datetime import date, timedelta
from decimal import Decimal

import pytest
from pyspark.sql import functions as F

from analytics_ml.forecast import forecast_features, metrics
from analytics_ml.kpis import kpi_cube

pytestmark = pytest.mark.spark


def test_cube_keeps_duplicates_and_separates_candidates(spark):
    timestamp = date(2011, 1, 1)
    fact = spark.createDataFrame(
        [
            (timestamp, "UK", "100", "42", 2, Decimal("3"), Decimal("6"), False),
            (timestamp, "UK", "100", "42", 2, Decimal("3"), Decimal("6"), False),
            (timestamp, "UK", "C100", "42", 1, Decimal("3"), Decimal("3"), True),
            (timestamp, "UK", "101", None, -1, Decimal("3"), Decimal("-3"), False),
        ],
        "invoice_date date, country string, invoice string, customer_id string, "
        "quantity long, price decimal(18,4), line_amount decimal(18,4), "
        "is_cancellation_candidate boolean",
    )
    rows = {
        row.line_category: row for row in kpi_cube(fact)
        .filter("grouping_level IN (6, 7)").collect()
    }
    assert rows[None].line_count == 4
    assert rows[None].gross_sales_amount == Decimal("12")
    assert rows[None].signed_line_amount == Decimal("12")
    assert rows[None].average_sales_invoice_amount == Decimal("12")
    assert rows["sale"].line_count == 2
    assert rows["cancellation_candidate"].signed_line_amount == Decimal("3")
    assert rows["adjustment"].identified_customer_count == 0


def test_forecast_windows_never_use_target_or_future_values(spark):
    start = date(2011, 1, 1)
    target = start + timedelta(days=28)
    daily = spark.createDataFrame(
        [(start + timedelta(days=i), float(i)) for i in range(30)],
        "target_date date, actual double",
    )
    changed = daily.withColumn(
        "actual", F.when(F.col("target_date") >= target, 999.0).otherwise(F.col("actual"))
    )
    expected = forecast_features(daily).filter(F.col("target_date") == target).first()
    observed = forecast_features(changed).filter(F.col("target_date") == target).first()
    assert observed.asDict() == {**expected.asDict(), "actual": 999.0}
    assert observed.lag_1 == 27
    assert observed.lag_7 == 21
    assert observed.prior_mean_28 == 13.5


def test_metrics_match_known_predictions_and_handle_zero_denominators(spark):
    schema = "actual double, prediction double"
    values = metrics(spark.createDataFrame([(2.0, 1.0), (4.0, 5.0)], schema))
    assert values == {"MAE": 1.0, "RMSE": 1.0, "R2": 0.0, "WAPE": 1 / 3}
    zeros = metrics(spark.createDataFrame([(0.0, 1.0), (0.0, 0.0)], schema))
    assert zeros["R2"] is None
    assert zeros["WAPE"] is None