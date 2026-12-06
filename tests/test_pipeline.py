from datetime import datetime
from decimal import Decimal

import pandas as pd
import pytest

from data_engineering.bronze.ingest_batch import ingest_parquet
from data_engineering.bronze.prepare import prepare_sheet, write_staging_parquet
from data_engineering.gold.build_gold import build_gold
from data_engineering.ops.publish_metrics import collect_metrics
from data_engineering.quality.gx_gate import validate_spark_frame
from data_engineering.silver.build_silver import build_silver
from data_engineering.simulator.transaction_simulator import build_event, write_jsonl
from data_engineering.streaming.ingest_stream import process_available

pytestmark = pytest.mark.spark

STAMP = datetime(2010, 12, 1, 8, 0, 0)
INGESTED_AT = "2026-12-05 12:00:00"


def _business(**overrides):
    row = {
        "Invoice": "100",
        "StockCode": "SKU",
        "Description": "Mug",
        "Quantity": 4,
        "InvoiceDate": STAMP,
        "Price": 2.0,
        "Customer ID": "42",
        "Country": "United Kingdom",
    }
    row.update(overrides)
    return row


def _land(spark, directory, rows, batch_id="batch-1"):
    frame = prepare_sheet(pd.DataFrame(rows), "online_retail_II.xlsx", "Year 2010-2011")
    parquet = directory / f"{batch_id}.parquet"
    write_staging_parquet(frame, parquet)
    target = directory / "bronze_batch"
    appended = ingest_parquet(spark, parquet, target, batch_id, INGESTED_AT)
    return target, appended


def test_bronze_batch_is_idempotent_and_keeps_new_rows(spark, tmp_path):
    target, appended = _land(spark, tmp_path, [_business()])
    assert appended == 1
    again = ingest_parquet(
        spark,
        tmp_path / "batch-1.parquet",
        target,
        "batch-1",
        INGESTED_AT,
    )
    assert again == 0
    assert spark.read.format("delta").load(str(target)).count() == 1

    second_dir = tmp_path / "second"
    second_dir.mkdir()
    frame = prepare_sheet(
        pd.DataFrame([_business(), _business(Invoice="101", Quantity=1)]),
        "online_retail_II.xlsx",
        "Year 2010-2011",
    )
    parquet = second_dir / "two.parquet"
    write_staging_parquet(frame, parquet)
    appended = ingest_parquet(spark, parquet, target, "batch-2", INGESTED_AT)
    assert appended == 1
    loaded = spark.read.format("delta").load(str(target))
    assert loaded.count() == 2
    assert set(loaded.columns) >= {"Invoice", "Customer ID", "_source_row_id", "_ingestion_mode"}
    assert loaded.select("_ingestion_mode").distinct().collect()[0][0] == "batch"


def test_stream_checkpoint_does_not_replay_committed_files(spark, tmp_path):
    inbox = tmp_path / "inbox"
    target = tmp_path / "bronze_stream"
    checkpoint = tmp_path / "checkpoint"
    first = build_event(
        event_id="evt-1",
        source_file="simulator",
        source_sheet="simulated",
        source_row_number=1,
        invoice="SIM-1",
        stock_code="SIM",
        description="Synthetic",
        quantity=2,
        invoice_date="2011-06-01 09:15:00",
        price=1.5,
        customer_id="SIM",
        country="France",
        event_timestamp="2026-12-05 23:50:00",
    )
    write_jsonl(inbox / "part-1.json", [first])
    process_available(
        spark,
        inbox,
        target,
        checkpoint,
        query_name="stream-a",
        deduplicate_events=False,
    )
    assert spark.read.format("delta").load(str(target)).count() == 1

    process_available(
        spark,
        inbox,
        target,
        checkpoint,
        query_name="stream-b",
        deduplicate_events=False,
    )
    assert spark.read.format("delta").load(str(target)).count() == 1

    second = build_event(
        event_id="evt-2",
        source_file="simulator",
        source_sheet="simulated",
        source_row_number=2,
        invoice="SIM-2",
        stock_code="SIM",
        description="Synthetic",
        quantity=1,
        invoice_date="2011-06-01 09:16:00",
        price=1.5,
        customer_id=None,
        country="France",
        event_timestamp="2026-12-05 23:51:00",
    )
    write_jsonl(inbox / "part-2.json", [second])
    process_available(
        spark,
        inbox,
        target,
        checkpoint,
        query_name="stream-c",
        deduplicate_events=False,
    )
    loaded = spark.read.format("delta").load(str(target))
    assert loaded.count() == 2
    modes = {row[0] for row in loaded.select("_ingestion_mode").distinct().collect()}
    assert modes == {"streaming"}
    assert loaded.filter(loaded["Customer ID"].isNull()).count() == 1


def test_reconciliation_keeps_one_row_and_quarantines_structural_gaps(spark, tmp_path):
    rows = [
        _business(),
        _business(Invoice="200"),
        _business(Invoice="200"),
        _business(Invoice=None, StockCode="MISSING"),
        _business(Invoice="300", Quantity=-3, **{"Customer ID": None}),
        _business(Invoice="C400", Quantity=-1, Price=0.0),
        _business(Invoice="C401", Quantity=3, Price=-1.0),
    ]
    batch_dir = tmp_path / "batch"
    batch_dir.mkdir()
    batch_path, appended = _land(spark, batch_dir, rows)
    assert appended == 7

    replay = build_event(
        event_id="replay-1",
        source_file="online_retail_II.xlsx",
        source_sheet="Year 2010-2011",
        source_row_number=1,
        invoice="CHANGED",
        stock_code="SKU",
        description="Mug",
        quantity=99,
        invoice_date="2010-12-01 08:00:00",
        price=9.0,
        customer_id="42",
        country="United Kingdom",
        event_timestamp="2026-12-05 18:00:00",
    )
    only_stream = build_event(
        event_id="stream-only",
        source_file="simulator",
        source_sheet="simulated",
        source_row_number=8,
        invoice="SIM-8",
        stock_code="SIM",
        description="Stream only",
        quantity=1,
        invoice_date="2011-01-01 10:00:00",
        price=3.0,
        customer_id="7",
        country="Germany",
        event_timestamp="2026-12-05 18:05:00",
    )
    inbox = tmp_path / "inbox"
    write_jsonl(inbox / "events.json", [replay, only_stream])
    stream_path = tmp_path / "bronze_stream"
    process_available(
        spark, inbox, stream_path, tmp_path / "checkpoint", query_name="reconcile-stream"
    )

    bronze_before = spark.read.format("delta").load(str(batch_path)).count()
    result = build_silver(
        spark,
        batch_path,
        stream_path,
        tmp_path / "silver",
        tmp_path / "quarantine",
        tmp_path / "gx.json",
    )
    bronze_after = spark.read.format("delta").load(str(batch_path)).count()
    assert bronze_after == bronze_before
    assert result["gx_accepted_success"] is True
    assert result["gx_reconciled_success"] is False

    silver = spark.read.format("delta").load(str(tmp_path / "silver"))
    quarantine = spark.read.format("delta").load(str(tmp_path / "quarantine"))
    # 7 batch source rows + 1 stream-only row. The replay shares source row 1.
    # One batch row is quarantined.
    assert result["reconciled_rows"] == 8
    assert quarantine.count() == 1
    assert silver.count() == 7

    shared = silver.filter(silver.source_row_number == 1).collect()[0]
    assert shared.quantity == 4
    assert shared.price == Decimal("2.0000")
    assert shared.line_amount == Decimal("8.0000")
    assert shared.seen_in_batch == 1
    assert shared.seen_in_stream == 1
    assert shared.bronze_event_count == 2
    assert shared.selected_ingestion_mode == "batch"
    assert "exact_duplicate_candidate" not in shared.quality_flags

    duplicates = silver.filter(silver.invoice == "200").collect()
    assert len(duplicates) == 2
    assert all("exact_duplicate_candidate" in row.quality_flags for row in duplicates)

    returned = silver.filter(silver.invoice == "300").collect()[0]
    assert returned.customer_id_missing is True
    assert "customer_id_missing" in returned.quality_flags
    assert "negative_quantity_without_cancellation_marker" in returned.quality_flags
    assert returned.customer_id is None

    cancellation = silver.filter(silver.invoice == "C400").collect()[0]
    assert cancellation.is_cancellation_candidate is True
    assert "negative_quantity" in cancellation.quality_flags
    assert "zero_price" in cancellation.quality_flags
    assert cancellation.line_amount == Decimal("0.0000")

    mismatch = silver.filter(silver.invoice == "C401").collect()[0]
    assert "cancellation_marker_without_negative_quantity" in mismatch.quality_flags
    assert "negative_price" in mismatch.quality_flags
    assert mismatch.quality_status == "accepted"

    rejected = quarantine.collect()[0]
    assert "invoice_missing" in rejected.hard_failures
    assert rejected.quality_status == "quarantined"

    gold_count = build_gold(spark, tmp_path / "silver", tmp_path / "gold")
    assert gold_count == silver.count()
    gold = spark.read.format("delta").load(str(tmp_path / "gold"))
    assert "line_amount" in gold.columns
    assert gold.filter(gold.invoice.isNull()).count() == 0

    metrics = collect_metrics(
        spark,
        {
            "bronze_batch_rows": batch_path,
            "bronze_stream_rows": stream_path,
            "silver_rows": tmp_path / "silver",
            "quarantine_rows": tmp_path / "quarantine",
            "gold_fact_rows": tmp_path / "gold",
        },
    )
    assert metrics["bronze_batch_rows"] == 7
    assert metrics["bronze_stream_rows"] == 2
    assert metrics["silver_rows"] == 7
    assert metrics["quarantine_rows"] == 1
    assert metrics["gold_fact_rows"] == 7
    assert metrics["rows_observed_on_both_paths"] == 1


def test_great_expectations_rejects_a_null_invoice(spark):
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    schema = StructType(
        [
            StructField("Invoice", StringType(), True),
            StructField("StockCode", StringType(), True),
            StructField("Quantity", LongType(), True),
            StructField("Price", DoubleType(), True),
            StructField("InvoiceDate", TimestampType(), True),
            StructField("Country", StringType(), True),
            StructField("_source_row_id", StringType(), True),
        ]
    )
    frame = spark.createDataFrame(
        [("100", "SKU", 1, 1.0, STAMP, "UK", "abc")],
        schema,
    )
    valid = validate_spark_frame(frame)
    assert valid["success"] is True
    assert all(item["unexpected_count"] == 0 for item in valid["expectations"])

    broken = spark.createDataFrame(
        [(None, "SKU", 1, 1.0, STAMP, "UK", "abc")],
        schema,
    )
    rejected = validate_spark_frame(broken)
    assert rejected["success"] is False
    invoice_check = next(item for item in rejected["expectations"] if item["column"] == "Invoice")
    assert invoice_check["unexpected_count"] == 1
