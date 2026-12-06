from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from data_engineering.common.schema import BUSINESS_COLUMNS


def _compact(column):
    return F.array_compact(column)


def apply_quality_rules(df: DataFrame) -> DataFrame:
    """Flag structural failures and proposed business anomalies.

    Structural failures quarantine a row. Business anomalies stay on the
    Silver row. Exact duplicates are detected after reconciliation, so two
    Bronze deliveries of the same ``source_row_id`` are not a duplicate.
    """
    invoice_text = F.upper(F.trim(F.col("Invoice").cast("string")))
    invoice_missing = F.col("Invoice").isNull() | (F.trim(F.col("Invoice").cast("string")) == "")
    stock_missing = F.col("StockCode").isNull() | (
        F.trim(F.col("StockCode").cast("string")) == ""
    )
    country_missing = F.col("Country").isNull() | (
        F.trim(F.col("Country").cast("string")) == ""
    )
    description_missing = F.col("Description").isNull() | (
        F.trim(F.col("Description").cast("string")) == ""
    )
    customer_missing = F.col("Customer ID").isNull() | (
        F.trim(F.col("Customer ID").cast("string")) == ""
    )
    quantity_missing = F.col("Quantity").isNull()
    price_missing = F.col("Price").isNull()
    date_missing = F.col("InvoiceDate").isNull()
    source_missing = F.col("_source_row_id").isNull() | (
        F.trim(F.col("_source_row_id").cast("string")) == ""
    )

    is_cancellation = (~invoice_missing) & invoice_text.startswith("C")
    negative_quantity = (~quantity_missing) & (F.col("Quantity") < F.lit(0))
    zero_quantity = (~quantity_missing) & (F.col("Quantity") == F.lit(0))
    negative_price = (~price_missing) & (F.col("Price") < F.lit(0))
    zero_price = (~price_missing) & (F.col("Price") == F.lit(0))

    duplicate_count = F.count(F.lit(1)).over(Window.partitionBy(*BUSINESS_COLUMNS))
    exact_duplicate = duplicate_count > F.lit(1)

    hard_failures = _compact(
        F.array(
            F.when(source_missing, F.lit("source_row_id_missing")),
            F.when(invoice_missing, F.lit("invoice_missing")),
            F.when(stock_missing, F.lit("stock_code_missing")),
            F.when(quantity_missing, F.lit("quantity_missing")),
            F.when(price_missing, F.lit("price_missing")),
            F.when(date_missing, F.lit("invoice_date_missing")),
            F.when(country_missing, F.lit("country_missing")),
        )
    )
    soft_flags = _compact(
        F.array(
            F.when(customer_missing, F.lit("customer_id_missing")),
            F.when(description_missing, F.lit("description_missing")),
            F.when(negative_quantity, F.lit("negative_quantity")),
            F.when(zero_quantity, F.lit("zero_quantity")),
            F.when(negative_price, F.lit("negative_price")),
            F.when(zero_price, F.lit("zero_price")),
            F.when(is_cancellation, F.lit("cancellation_candidate")),
            F.when(
                negative_quantity & (~is_cancellation),
                F.lit("negative_quantity_without_cancellation_marker"),
            ),
            F.when(
                is_cancellation & (~quantity_missing) & (F.col("Quantity") >= F.lit(0)),
                F.lit("cancellation_marker_without_negative_quantity"),
            ),
            F.when(exact_duplicate, F.lit("exact_duplicate_candidate")),
        )
    )
    return (
        df.withColumn("_hard_failures", hard_failures)
        .withColumn("_soft_flags", soft_flags)
        .withColumn("_is_cancellation_candidate", is_cancellation)
        .withColumn("_customer_id_missing", customer_missing)
    )
