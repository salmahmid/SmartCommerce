"""Land Kafka Connect JSON records in Bronze streaming.

The file-source path in ``ingest_stream`` stays unchanged. This module is the
JDBC Source path: one Kafka record becomes one Bronze row, including topic,
partition, offset and the Kafka timestamp. A second delivery of the same
offset is ignored. A business replay is a new offset and stays in Bronze.
"""

import argparse
from pathlib import Path

from pyspark.sql import functions as F

from data_engineering.common.paths import BRONZE_STREAM, KAFKA_CHECKPOINT

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.0"
DEFAULT_TOPIC = "smartcommerce.transactions.raw"


def _json_text(field: str):
    return F.get_json_object(F.col("_kafka_value"), f"$.{field}")


def _json_timestamp(field: str):
    """Accept an ISO string or an epoch number written by JsonConverter."""
    raw = _json_text(field)
    digits = raw.rlike("^[0-9]+$")
    length = F.length(raw)
    return F.coalesce(
        F.when(digits & (length >= 12), F.timestamp_millis(raw.cast("long"))),
        F.when(digits & (length <= 11), F.timestamp_seconds(raw.cast("long"))),
        F.to_timestamp(raw, "yyyy-MM-dd HH:mm:ss"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss.SSSX"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ssX"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"),
        F.to_timestamp(raw, "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        F.to_timestamp(raw),
    )


def align_kafka(batch_df, spark_batch_id: int):
    """Map one micro-batch of Kafka rows onto the streaming Bronze schema.

    ``_bronze_event_id`` is the hash of topic, partition and offset, so the
    same Kafka record keeps the same id after a restart. ``_source_row_id``
    stays the source coordinate and is not replaced by the Kafka offset.
    ``_ingestion_timestamp`` is the Kafka record timestamp, which does not
    change if the micro-batch is recomputed.
    """
    prepared = batch_df.select(
        F.col("topic").cast("string").alias("_kafka_topic"),
        F.col("partition").cast("int").alias("_kafka_partition"),
        F.col("offset").cast("long").alias("_kafka_offset"),
        F.col("timestamp").cast("timestamp").alias("_kafka_timestamp"),
        F.col("value").cast("string").alias("_kafka_value"),
    ).filter(F.col("_kafka_value").isNotNull())

    source_row_number = _json_text("source_row_number").cast("long")
    excel_row = F.coalesce(
        _json_text("excel_row_number").cast("long"),
        source_row_number + F.lit(1),
    )
    batch_label = f"kafka-{spark_batch_id}"
    return prepared.select(
        _json_text("invoice").alias("Invoice"),
        _json_text("stock_code").alias("StockCode"),
        _json_text("description").alias("Description"),
        _json_text("quantity").cast("long").alias("Quantity"),
        _json_timestamp("invoice_date").alias("InvoiceDate"),
        _json_text("price").cast("double").alias("Price"),
        _json_text("customer_id").alias("Customer ID"),
        _json_text("country").alias("Country"),
        _json_text("source_row_id").alias("_source_row_id"),
        _json_text("source_file").alias("_source_file"),
        _json_text("source_sheet").alias("_source_sheet"),
        source_row_number.alias("_source_row_number"),
        excel_row.alias("_excel_row_number"),
        F.lit("streaming").alias("_ingestion_mode"),
        F.col("_kafka_timestamp").alias("_ingestion_timestamp"),
        F.lit(batch_label).alias("_batch_id"),
        F.sha2(
            F.concat_ws(
                "|",
                F.col("_kafka_topic"),
                F.col("_kafka_partition").cast("string"),
                F.col("_kafka_offset").cast("string"),
            ),
            256,
        ).alias("_bronze_event_id"),
        _json_timestamp("event_timestamp").alias("_event_timestamp"),
        F.col("_kafka_topic"),
        F.col("_kafka_partition"),
        F.col("_kafka_offset"),
        F.col("_kafka_timestamp"),
        F.col("_kafka_value"),
    )


def append_new_kafka_rows(spark, aligned, target: Path) -> int:
    """Append Kafka rows whose topic, partition and offset are new."""
    from delta.tables import DeltaTable

    target.mkdir(parents=True, exist_ok=True)
    target_path = str(target)
    if DeltaTable.isDeltaTable(spark, target_path):
        existing = (
            spark.read.format("delta")
            .load(target_path)
            .select("_kafka_topic", "_kafka_partition", "_kafka_offset")
            .dropDuplicates()
        )
        aligned = aligned.join(
            existing,
            ["_kafka_topic", "_kafka_partition", "_kafka_offset"],
            "left_anti",
        )
    pending = aligned.count()
    if pending == 0:
        return 0
    aligned.write.format("delta").mode("append").save(target_path)
    return pending


def process_kafka_available(
    spark,
    bootstrap: str,
    topic: str,
    target: Path,
    checkpoint: Path,
    query_name: str = "retail-kafka",
) -> int | None:
    """Read the offsets available now, land them, and stop.

    The checkpoint is the resume point. ``append_new_kafka_rows`` also
    ignores an offset already stored in Bronze, so a recomputed micro-batch
    does not duplicate a record.
    """
    target.mkdir(parents=True, exist_ok=True)
    checkpoint.mkdir(parents=True, exist_ok=True)
    source = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    def land(batch_df, batch_id: int) -> None:
        if batch_df.isEmpty():
            return
        append_new_kafka_rows(spark, align_kafka(batch_df, batch_id), target)

    query = (
        source.writeStream.queryName(query_name)
        .foreachBatch(land)
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()
    progress = query.lastProgress
    if not progress:
        return None
    return int(progress.get("numInputRows") or 0)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Land available Kafka records in Bronze")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--target", type=Path, default=BRONZE_STREAM)
    parser.add_argument("--checkpoint", type=Path, default=KAFKA_CHECKPOINT)
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark(
        "smartcommerce-bronze-kafka",
        extra_packages=[KAFKA_PACKAGE],
    )
    try:
        process_kafka_available(
            spark, args.bootstrap, args.topic, args.target, args.checkpoint
        )
        count = spark.read.format("delta").load(str(args.target)).count()
    finally:
        spark.stop()
    print({"bronze_stream_rows": count, "topic": args.topic})


if __name__ == "__main__":
    main()
