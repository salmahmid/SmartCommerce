import argparse
from pathlib import Path

from pyspark.sql import functions as F

from data_engineering.common.paths import (
    BRONZE_BATCH,
    BRONZE_STREAM,
    GX_REPORT,
    QUARANTINE,
    SILVER,
)
from data_engineering.common.schema import RULE_SET_VERSION
from data_engineering.quality.gx_gate import validate_spark_frame, write_gx_report
from data_engineering.quality.spark_rules import apply_quality_rules


def read_bronze(spark, path: Path):
    if (path / "_delta_log").is_dir():
        return spark.read.format("delta").load(str(path))
    return None


def reconcile(batch_df, stream_df):
    """One output row per source id. Batch payload wins when both paths saw it.

    Quantities are not added together. A line observed by batch and streaming
    stays a single line.
    """
    frames = []
    if batch_df is not None:
        frames.append(batch_df.withColumn("_origin_rank", F.lit(0)))
    if stream_df is not None:
        frames.append(stream_df.withColumn("_origin_rank", F.lit(1)))
    if not frames:
        raise FileNotFoundError("Bronze batch and Bronze stream are both absent")

    combined = frames[0]
    for other in frames[1:]:
        combined = combined.unionByName(other, allowMissingColumns=True)

    missing_identity = combined.filter(
        F.col("_source_row_id").isNull() | (F.trim(F.col("_source_row_id")) == "")
    ).count()
    if missing_identity:
        raise ValueError(f"{missing_identity} Bronze rows have no source_row_id")

    from pyspark.sql.window import Window

    # Batch wins. Two streaming deliveries of the same source id keep the
    # later Kafka timestamp, then the later offset. File-source Bronze has
    # no Kafka offset, so that tie-break stays inactive there.
    order = [
        F.col("_origin_rank").asc(),
        F.col("_ingestion_timestamp").desc_nulls_last(),
    ]
    if "_kafka_offset" in combined.columns:
        order.append(F.col("_kafka_offset").desc_nulls_last())
    order.append(F.col("_bronze_event_id").asc_nulls_last())
    ranked = combined.withColumn(
        "_rn",
        F.row_number().over(Window.partitionBy("_source_row_id").orderBy(*order)),
    )
    chosen = ranked.filter(F.col("_rn") == 1).drop("_rn", "_origin_rank")
    presence = combined.groupBy("_source_row_id").agg(
        F.max(F.when(F.col("_ingestion_mode") == "batch", F.lit(1)).otherwise(F.lit(0))).alias(
            "seen_in_batch"
        ),
        F.max(
            F.when(F.col("_ingestion_mode") == "streaming", F.lit(1)).otherwise(F.lit(0))
        ).alias("seen_in_stream"),
        F.count(F.lit(1)).alias("bronze_event_count"),
        F.min("_ingestion_timestamp").alias("first_ingestion_timestamp"),
        F.max("_ingestion_timestamp").alias("last_ingestion_timestamp"),
    )
    return chosen.join(presence, "_source_row_id", "inner")


def _blank_to_null(column: str):
    text = F.trim(F.col(column).cast("string"))
    return F.when(F.col(column).isNull() | (text == ""), F.lit(None)).otherwise(text)


def to_silver(classified):
    price = F.round(F.col("Price").cast("decimal(18,6)"), 4).cast("decimal(18,4)")
    quantity = F.col("Quantity").cast("decimal(18,4)")
    return classified.select(
        F.col("_source_row_id").alias("source_row_id"),
        _blank_to_null("Invoice").alias("invoice"),
        F.col("InvoiceDate").alias("invoice_date"),
        F.col("InvoiceDate").alias("business_timestamp"),
        _blank_to_null("StockCode").alias("stock_code"),
        _blank_to_null("Description").alias("description"),
        F.col("Quantity").cast("long").alias("quantity"),
        price.alias("price"),
        F.col("Price").cast("double").alias("price_raw"),
        (quantity * price).cast("decimal(18,4)").alias("line_amount"),
        _blank_to_null("Customer ID").alias("customer_id"),
        F.col("_customer_id_missing").alias("customer_id_missing"),
        _blank_to_null("Country").alias("country"),
        F.col("_is_cancellation_candidate").alias("is_cancellation_candidate"),
        F.col("_soft_flags").alias("quality_flags"),
        F.lit("accepted").alias("quality_status"),
        F.lit(RULE_SET_VERSION).alias("rule_set_version"),
        F.col("seen_in_batch"),
        F.col("seen_in_stream"),
        F.col("bronze_event_count"),
        F.col("first_ingestion_timestamp"),
        F.col("last_ingestion_timestamp"),
        F.col("_ingestion_mode").alias("selected_ingestion_mode"),
        F.col("_ingestion_timestamp").alias("selected_ingestion_timestamp"),
        F.col("_event_timestamp").alias("event_timestamp"),
        F.col("_bronze_event_id").alias("bronze_event_id"),
        F.col("_source_file").alias("source_file"),
        F.col("_source_sheet").alias("source_sheet"),
        F.col("_source_row_number").alias("source_row_number"),
        F.col("_excel_row_number").alias("excel_row_number"),
        F.col("_batch_id").alias("batch_id"),
    )


def to_quarantine(classified):
    return classified.select(
        F.col("_source_row_id").alias("source_row_id"),
        F.col("Invoice"),
        F.col("StockCode"),
        F.col("Description"),
        F.col("Quantity"),
        F.col("InvoiceDate"),
        F.col("Price"),
        F.col("Customer ID"),
        F.col("Country"),
        F.col("_hard_failures").alias("hard_failures"),
        F.col("_soft_flags").alias("quality_flags"),
        F.lit("quarantined").alias("quality_status"),
        F.lit(RULE_SET_VERSION).alias("rule_set_version"),
        F.col("seen_in_batch"),
        F.col("seen_in_stream"),
        F.col("bronze_event_count"),
        F.col("_source_file").alias("source_file"),
        F.col("_source_sheet").alias("source_sheet"),
        F.col("_source_row_number").alias("source_row_number"),
        F.col("_bronze_event_id").alias("bronze_event_id"),
        F.col("_ingestion_mode").alias("selected_ingestion_mode"),
    )


def _overwrite(df, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(path))
    )


def build_silver(
    spark,
    batch_path: Path,
    stream_path: Path,
    silver_path: Path,
    quarantine_path: Path,
    gx_report_path: Path | None = None,
) -> dict:
    batch_df = read_bronze(spark, batch_path)
    stream_df = read_bronze(spark, stream_path)
    reconciled = reconcile(batch_df, stream_df)
    classified = apply_quality_rules(reconciled)
    failed = classified.filter(F.size(F.col("_hard_failures")) > 0)
    accepted = classified.filter(F.size(F.col("_hard_failures")) == 0)

    gx_payload = {"rule_set_version": RULE_SET_VERSION}
    if accepted.limit(1).count() == 0:
        gx_payload["accepted"] = {
            "success": True,
            "skipped": "no accepted rows",
            "rule_set_version": RULE_SET_VERSION,
        }
    else:
        accepted_summary = validate_spark_frame(accepted)
        gx_payload["accepted"] = accepted_summary
        if not accepted_summary["success"]:
            raise RuntimeError(
                "Great Expectations rejected the accepted Silver partition: "
                f"{accepted_summary}"
            )
    gx_payload["reconciled"] = validate_spark_frame(reconciled)
    if gx_report_path is not None:
        write_gx_report(gx_payload, gx_report_path)

    silver = to_silver(accepted)
    quarantine = to_quarantine(failed)
    _overwrite(silver, silver_path)
    _overwrite(quarantine, quarantine_path)
    return {
        "reconciled_rows": reconciled.count(),
        "silver_rows": silver.count(),
        "quarantine_rows": quarantine.count(),
        "gx_accepted_success": gx_payload["accepted"]["success"],
        "gx_reconciled_success": gx_payload["reconciled"]["success"],
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Reconcile Bronze into Silver")
    parser.add_argument("--batch", type=Path, default=BRONZE_BATCH)
    parser.add_argument("--stream", type=Path, default=BRONZE_STREAM)
    parser.add_argument("--silver", type=Path, default=SILVER)
    parser.add_argument("--quarantine", type=Path, default=QUARANTINE)
    parser.add_argument("--gx-report", type=Path, default=GX_REPORT)
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-silver")
    try:
        result = build_silver(
            spark,
            args.batch,
            args.stream,
            args.silver,
            args.quarantine,
            args.gx_report,
        )
    finally:
        spark.stop()
    print(result)


if __name__ == "__main__":
    main()
