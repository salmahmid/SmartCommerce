import argparse
from pathlib import Path

from pyspark.sql import functions as F

from data_engineering.bronze.prepare import workbook_to_frame, write_staging_parquet
from data_engineering.common.paths import BRONZE_BATCH, SOURCE_XLSX, STAGING_PARQUET
from data_engineering.common.schema import BRONZE_TECHNICAL_COLUMNS, BUSINESS_COLUMNS


def align_batch(spark_df, batch_id: str, ingestion_timestamp: str):
    """Cast a prepared parquet frame onto the Bronze batch schema.

    Pandas is not passed through ``createDataFrame``. PySpark 4.1 warns that
    pandas 3 is unsupported on the Arrow path, so the landing file is Parquet.
    """
    event_id = F.sha2(
        F.concat_ws(
            "|",
            F.col("_source_row_id"),
            F.lit("batch"),
            F.lit(batch_id),
        ),
        256,
    )
    return spark_df.select(
        F.col("Invoice").cast("string").alias("Invoice"),
        F.col("StockCode").cast("string").alias("StockCode"),
        F.col("Description").cast("string").alias("Description"),
        F.col("Quantity").cast("long").alias("Quantity"),
        F.col("InvoiceDate").cast("timestamp").alias("InvoiceDate"),
        F.col("Price").cast("double").alias("Price"),
        F.col("Customer ID").cast("string").alias("Customer ID"),
        F.col("Country").cast("string").alias("Country"),
        F.col("_source_row_id").cast("string").alias("_source_row_id"),
        F.col("_source_file").cast("string").alias("_source_file"),
        F.col("_source_sheet").cast("string").alias("_source_sheet"),
        F.col("_source_row_number").cast("long").alias("_source_row_number"),
        F.col("_excel_row_number").cast("long").alias("_excel_row_number"),
        F.lit("batch").alias("_ingestion_mode"),
        F.to_timestamp(F.lit(ingestion_timestamp)).alias("_ingestion_timestamp"),
        F.lit(batch_id).alias("_batch_id"),
        event_id.alias("_bronze_event_id"),
        F.lit(None).cast("timestamp").alias("_event_timestamp"),
    )


def append_new_batch_rows(spark, aligned, target: Path) -> int:
    """Append batch rows whose source id is not already in Bronze.

    Existing Bronze rows are left in place. A second run of the same extract
    does not create a second copy.
    """
    from delta.tables import DeltaTable

    target.mkdir(parents=True, exist_ok=True)
    target_path = str(target)
    if DeltaTable.isDeltaTable(spark, target_path):
        existing = (
            spark.read.format("delta")
            .load(target_path)
            .where(F.col("_ingestion_mode") == "batch")
            .select("_source_row_id")
            .dropDuplicates()
        )
        aligned = aligned.join(existing, "_source_row_id", "left_anti")
    pending = aligned.count()
    if pending == 0:
        return 0
    (
        aligned.write.format("delta")
        .mode("append")
        .option("mergeSchema", "false")
        .save(target_path)
    )
    return pending


def ingest_parquet(
    spark,
    parquet_path: Path,
    target: Path,
    batch_id: str,
    ingestion_timestamp: str,
) -> int:
    source = spark.read.parquet(str(parquet_path))
    aligned = align_batch(source, batch_id, ingestion_timestamp)
    return append_new_batch_rows(spark, aligned, target)


def ingest_workbook(
    spark,
    workbook: Path,
    staging_parquet: Path,
    target: Path,
    batch_id: str,
    ingestion_timestamp: str,
) -> dict:
    frame = workbook_to_frame(workbook)
    staged_rows = write_staging_parquet(frame, staging_parquet)
    appended = ingest_parquet(
        spark, staging_parquet, target, batch_id, ingestion_timestamp
    )
    return {
        "staged_rows": staged_rows,
        "appended_rows": appended,
        "columns": BUSINESS_COLUMNS + BRONZE_TECHNICAL_COLUMNS,
    }


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Land Online Retail II in Bronze")
    parser.add_argument("--data", type=Path, default=SOURCE_XLSX)
    parser.add_argument("--staging", type=Path, default=STAGING_PARQUET)
    parser.add_argument("--target", type=Path, default=BRONZE_BATCH)
    parser.add_argument("--batch-id", default="online-retail-ii-full")
    parser.add_argument("--ingestion-timestamp", default="2026-12-05 23:45:00")
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-bronze-batch")
    try:
        result = ingest_workbook(
            spark,
            args.data,
            args.staging,
            args.target,
            args.batch_id,
            args.ingestion_timestamp,
        )
    finally:
        spark.stop()
    print(result)


if __name__ == "__main__":
    main()
