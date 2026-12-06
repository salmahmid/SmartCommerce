import argparse
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from data_engineering.common.paths import BRONZE_STREAM, STREAM_CHECKPOINT, STREAM_INBOX

STREAM_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_timestamp", StringType(), True),
        StructField("source_file", StringType(), False),
        StructField("source_sheet", StringType(), False),
        StructField("source_row_number", LongType(), False),
        StructField("excel_row_number", LongType(), True),
        StructField("source_row_id", StringType(), False),
        StructField("Invoice", StringType(), True),
        StructField("StockCode", StringType(), True),
        StructField("Description", StringType(), True),
        StructField("Quantity", LongType(), True),
        StructField("InvoiceDate", StringType(), True),
        StructField("Price", DoubleType(), True),
        StructField("Customer ID", StringType(), True),
        StructField("Country", StringType(), True),
    ]
)

TIMESTAMP_PATTERN = "yyyy-MM-dd HH:mm:ss"


def align_stream(batch_df, spark_batch_id: int):
    batch_label = f"stream-{spark_batch_id}"
    return batch_df.select(
        F.col("Invoice").cast("string").alias("Invoice"),
        F.col("StockCode").cast("string").alias("StockCode"),
        F.col("Description").cast("string").alias("Description"),
        F.col("Quantity").cast("long").alias("Quantity"),
        F.to_timestamp(F.col("InvoiceDate"), TIMESTAMP_PATTERN).alias("InvoiceDate"),
        F.col("Price").cast("double").alias("Price"),
        F.col("Customer ID").cast("string").alias("Customer ID"),
        F.col("Country").cast("string").alias("Country"),
        F.col("source_row_id").alias("_source_row_id"),
        F.col("source_file").alias("_source_file"),
        F.col("source_sheet").alias("_source_sheet"),
        F.col("source_row_number").cast("long").alias("_source_row_number"),
        F.col("excel_row_number").cast("long").alias("_excel_row_number"),
        F.lit("streaming").alias("_ingestion_mode"),
        F.current_timestamp().alias("_ingestion_timestamp"),
        F.lit(batch_label).alias("_batch_id"),
        F.sha2(
            F.concat_ws("|", F.col("event_id"), F.lit("streaming"), F.lit(batch_label)),
            256,
        ).alias("_bronze_event_id"),
        F.to_timestamp(F.col("event_timestamp"), TIMESTAMP_PATTERN).alias("_event_timestamp"),
    )


def process_available(
    spark,
    inbox: Path,
    target: Path,
    checkpoint: Path,
    query_name: str = "retail-stream",
    deduplicate_events: bool = True,
) -> None:
    """Read newly arrived JSON files once, then stop.

    The checkpoint records which files were committed. A restart with the
    same checkpoint does not append those files again. ``event_timestamp``
    is the simulator clock. ``_ingestion_timestamp`` is the landing clock.
    ``InvoiceDate`` stays the business clock.
    """
    inbox.mkdir(parents=True, exist_ok=True)
    target.mkdir(parents=True, exist_ok=True)
    checkpoint.mkdir(parents=True, exist_ok=True)

    source = (
        spark.readStream.schema(STREAM_SCHEMA)
        .option("mode", "FAILFAST")
        .option("cleanSource", "off")
        .json(str(inbox))
    )

    def land(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        aligned = align_stream(batch_df, batch_id)
        from delta.tables import DeltaTable

        target_path = str(target)
        if deduplicate_events and DeltaTable.isDeltaTable(spark, target_path):
            existing = spark.read.format("delta").load(target_path).select("_bronze_event_id")
            aligned = aligned.join(existing, "_bronze_event_id", "left_anti")
        if aligned.isEmpty():
            return
        aligned.write.format("delta").mode("append").save(target_path)

    query = (
        source.writeStream.queryName(query_name)
        .foreachBatch(land)
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Land available stream files in Bronze")
    parser.add_argument("--inbox", type=Path, default=STREAM_INBOX)
    parser.add_argument("--target", type=Path, default=BRONZE_STREAM)
    parser.add_argument("--checkpoint", type=Path, default=STREAM_CHECKPOINT)
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-bronze-stream")
    try:
        process_available(spark, args.inbox, args.target, args.checkpoint)
        count = spark.read.format("delta").load(str(args.target)).count()
    finally:
        spark.stop()
    print({"bronze_stream_rows": count})


if __name__ == "__main__":
    main()
