"""Read-only exploration and proposed business KPIs for Gold order lines."""

import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, functions as F

from data_engineering.common.paths import GOLD_FACT
from data_engineering.common.schema import GOLD_FACT_COLUMNS
from data_engineering.common.spark_session import build_spark


def load_fact(spark: SparkSession, path: Path) -> DataFrame:
    fact = spark.read.format("delta").load(str(path))
    missing = sorted(set(GOLD_FACT_COLUMNS) - set(fact.columns))
    if missing:
        raise ValueError(f"Colonnes Gold manquantes : {', '.join(missing)}")
    return fact


def profile(fact: DataFrame) -> DataFrame:
    return fact.agg(
        F.count("*").alias("line_count"),
        F.count_distinct("source_row_id").alias("distinct_source_row_ids"),
        F.min("invoice_date").alias("first_invoice_timestamp"),
        F.max("invoice_date").alias("last_invoice_timestamp"),
        F.count_distinct("invoice").alias("invoice_count"),
        F.count_distinct("stock_code").alias("product_count"),
        F.count_distinct("country").alias("country_count"),
        F.count_if(F.col("customer_id_missing")).alias("missing_customer_lines"),
        F.count_if(F.array_contains("quality_flags", "exact_duplicate_candidate"))
        .alias("duplicate_candidate_lines"),
        F.percentile_approx("line_amount", [0.01, 0.5, 0.99]).alias("amount_p01_p50_p99"),
    )


def classified_lines(fact: DataFrame) -> DataFrame:
    category = (
        F.when(F.col("is_cancellation_candidate"), F.lit("cancellation_candidate"))
        .when((F.col("quantity") > 0) & (F.col("price") > 0), F.lit("sale"))
        .otherwise(F.lit("adjustment"))
    )
    return fact.withColumn("line_category", category)


def kpi_cube(fact: DataFrame) -> DataFrame:
    categories = classified_lines(fact).select(
        F.trunc(F.to_date("invoice_date"), "month").alias("invoice_month"),
        "country", "line_category", "invoice", "customer_id", "quantity", "line_amount",
    )
    return categories.sparkSession.sql(
        """
        SELECT invoice_month, country, line_category,
               grouping_id(invoice_month, country, line_category) AS grouping_level,
               count(*) AS line_count,
               count(DISTINCT invoice) AS invoice_count,
               count(DISTINCT customer_id) AS identified_customer_count,
               sum(quantity) AS signed_quantity,
               sum(line_amount) AS signed_line_amount,
               sum(CASE WHEN line_category = 'sale' THEN line_amount ELSE 0 END)
                   AS gross_sales_amount,
               count(DISTINCT CASE WHEN line_category = 'sale' THEN invoice END)
                   AS sales_invoice_count
        FROM {categories}
        GROUP BY CUBE(invoice_month, country, line_category)
        """,
        categories=categories,
    ).withColumn(
        "average_sales_invoice_amount",
        F.round(F.try_divide("gross_sales_amount", "sales_invoice_count"), 4),
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gold", type=Path, default=GOLD_FACT)
    parser.add_argument("--expected-count", type=int)
    parser.add_argument("--cube-output", type=Path, help="Nouveau répertoire Parquet du cube")
    args = parser.parse_args()

    spark = build_spark("smartcommerce-analytics")
    try:
        fact = load_fact(spark, args.gold)
        fact.printSchema()
        summary = profile(fact).first()
        print(summary.asDict())
        if args.expected_count is not None and summary.line_count != args.expected_count:
            raise ValueError(f"Gold : {summary.line_count} lignes, attendu {args.expected_count}")
        if summary.line_count != summary.distinct_source_row_ids:
            raise ValueError("Gold : grain source_row_id non respecté")
        cube = kpi_cube(fact)
        cube.filter("grouping_level IN (6, 7)").orderBy(
            "grouping_level", "line_category"
        ).show(truncate=False)
        if args.cube_output is not None:
            cube.write.parquet(str(args.cube_output))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()