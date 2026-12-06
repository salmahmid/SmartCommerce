import json
from datetime import datetime

import pytest
from pyspark.sql.types import (
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

import pandas as pd

from data_engineering.bronze.prepare import prepare_sheet
from data_engineering.common.identity import source_row_id
from data_engineering.silver.build_silver import reconcile
from data_engineering.streaming.ingest_kafka import align_kafka, append_new_kafka_rows
from data_engineering.streaming.ingest_stream import align_stream
from data_engineering.streaming.lambda_scenario import SOURCE_FILE, SOURCE_SHEET, first_wave

pytestmark = pytest.mark.spark

KAFKA_SCHEMA = StructType(
    [
        StructField("topic", StringType(), False),
        StructField("partition", LongType(), False),
        StructField("offset", LongType(), False),
        StructField("timestamp", TimestampType(), False),
        StructField("value", StringType(), False),
    ]
)

BRONZE_SCHEMA = StructType(
    [
        StructField("_source_row_id", StringType(), False),
        StructField("_ingestion_mode", StringType(), False),
        StructField("_ingestion_timestamp", TimestampType(), False),
        StructField("_bronze_event_id", StringType(), False),
        StructField("_kafka_offset", LongType(), True),
        StructField("Quantity", LongType(), True),
        StructField("Invoice", StringType(), True),
    ]
)


def _payload(**overrides):
    body = {
        "event_id": "e1",
        "event_timestamp": 1796518800000,
        "source_file": SOURCE_FILE,
        "source_sheet": SOURCE_SHEET,
        "source_row_number": 5,
        "excel_row_number": 6,
        "source_row_id": "abc",
        "invoice": "S-500",
        "stock_code": "SKU",
        "description": "Demo line",
        "quantity": 2,
        "invoice_date": "2011-03-01 10:00:00",
        "price": 1.5,
        "customer_id": "7",
        "country": "France",
    }
    body.update(overrides)
    return json.dumps(body)


def _kafka_frame(spark, rows):
    return spark.createDataFrame(rows, schema=KAFKA_SCHEMA)


def test_replay_uses_the_same_source_row_id_as_the_batch_line():
    replay = next(event for event in first_wave() if event["event_id"] == "demo-replay-historical")
    assert replay["source_row_number"] == 1
    assert replay["source_row_id"] == source_row_id(SOURCE_FILE, SOURCE_SHEET, 1)
    assert replay["invoice"] == "CHANGED"
    assert replay["quantity"] == 99
    frame = prepare_sheet(
        pd.DataFrame(
            [
                {
                    "Invoice": "H-100",
                    "StockCode": "SKU",
                    "Description": "Demo line",
                    "Quantity": 4,
                    "InvoiceDate": pd.Timestamp("2011-03-01 10:00:00"),
                    "Price": 1.5,
                    "Customer ID": "42",
                    "Country": "France",
                }
            ]
        ),
        SOURCE_FILE,
        SOURCE_SHEET,
    )
    assert frame.loc[0, "_source_row_id"] == replay["source_row_id"]


def test_kafka_record_keeps_offset_metadata_and_source_id(spark, tmp_path):
    frame = _kafka_frame(
        spark,
        [
            (
                "smartcommerce.transactions.raw",
                0,
                4,
                datetime(2026, 12, 6, 1, 0, 0),
                _payload(),
            )
        ],
    )
    aligned = align_kafka(frame, 0)
    row = aligned.collect()[0]
    assert row["Invoice"] == "S-500"
    assert row["Quantity"] == 2
    assert row["_source_row_id"] == "abc"
    assert row["_kafka_topic"] == "smartcommerce.transactions.raw"
    assert row["_kafka_partition"] == 0
    assert row["_kafka_offset"] == 4
    assert row["_kafka_timestamp"] == datetime(2026, 12, 6, 1, 0, 0)
    assert row["_ingestion_timestamp"] == datetime(2026, 12, 6, 1, 0, 0)
    assert row["_event_timestamp"] == datetime(2026, 12, 6, 1, 0, 0)
    assert row["InvoiceDate"] == datetime(2011, 3, 1, 10, 0, 0)
    assert row["_ingestion_mode"] == "streaming"
    assert row["_kafka_value"].startswith("{")
    target = tmp_path / "bronze"
    assert append_new_kafka_rows(spark, aligned, target) == 1
    assert append_new_kafka_rows(spark, aligned, target) == 0
    assert spark.read.format("delta").load(str(target)).count() == 1


def test_a_new_offset_with_the_same_source_id_stays_in_bronze(spark, tmp_path):
    stamp = datetime(2026, 12, 6, 1, 0, 0)
    frame = _kafka_frame(
        spark,
        [
            ("smartcommerce.transactions.raw", 0, 1, stamp, _payload(quantity=2)),
            (
                "smartcommerce.transactions.raw",
                0,
                2,
                stamp,
                _payload(quantity=8, event_id="e2"),
            ),
        ],
    )
    aligned = align_kafka(frame, 1)
    target = tmp_path / "bronze"
    assert append_new_kafka_rows(spark, aligned, target) == 2
    loaded = spark.read.format("delta").load(str(target))
    assert loaded.select("_source_row_id").distinct().count() == 1
    assert loaded.select("_kafka_offset").distinct().count() == 2


def test_file_source_alignment_has_no_kafka_columns(spark):
    source = spark.createDataFrame(
        [
            (
                "evt-1",
                "2026-12-05 23:50:00",
                "simulator",
                "simulated",
                1,
                2,
                "row-1",
                "SIM-1",
                "SIM",
                "Synthetic",
                2,
                "2011-06-01 09:15:00",
                1.5,
                "SIM",
                "France",
            )
        ],
        schema="event_id string, event_timestamp string, source_file string, "
        "source_sheet string, source_row_number long, excel_row_number long, "
        "source_row_id string, Invoice string, StockCode string, Description string, "
        "Quantity long, InvoiceDate string, Price double, `Customer ID` string, Country string",
    )
    aligned = align_stream(source, 0)
    assert "_kafka_offset" not in aligned.columns
    assert aligned.collect()[0]["_ingestion_mode"] == "streaming"


def test_batch_wins_and_a_later_kafka_offset_breaks_a_timestamp_tie(spark):
    stamp = datetime(2026, 12, 6, 1, 0, 0)
    later = datetime(2026, 12, 6, 1, 5, 0)
    batch = spark.createDataFrame(
        [("row-1", "batch", stamp, "batch-event", None, 4, "H-100")],
        schema=BRONZE_SCHEMA,
    )
    stream = spark.createDataFrame(
        [
            ("row-1", "streaming", later, "stream-event", 3, 99, "CHANGED"),
            ("row-5", "streaming", stamp, "first", 1, 2, "S-500"),
            ("row-5", "streaming", stamp, "second", 2, 8, "S-500"),
        ],
        schema=BRONZE_SCHEMA,
    )
    chosen = reconcile(batch, stream)
    historical = chosen.filter(chosen["_source_row_id"] == "row-1").collect()[0]
    replayed_new = chosen.filter(chosen["_source_row_id"] == "row-5").collect()[0]
    assert historical["Quantity"] == 4
    assert historical["Invoice"] == "H-100"
    assert historical["seen_in_batch"] == 1
    assert historical["seen_in_stream"] == 1
    assert historical["bronze_event_count"] == 2
    assert replayed_new["Quantity"] == 8
    assert replayed_new["bronze_event_count"] == 2
