"""Run the isolated Lambda scenario against Kafka Connect.

Expected counts are fixed in ``data_engineering/ops/lambda_scenario/expected.json``
before the run. This module writes what it actually observes. It does not
read or write the historical Bronze, Silver or Gold tables.
"""

import json
import os
import shutil
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from data_engineering.bronze.ingest_batch import ingest_parquet
from data_engineering.bronze.prepare import prepare_sheet, write_staging_parquet
from data_engineering.common.identity import source_row_id
from data_engineering.common.paths import (
    BRONZE_BATCH,
    GOLD_FACT,
    LAMBDA_BRONZE_BATCH,
    LAMBDA_BRONZE_STREAM,
    LAMBDA_CHECKPOINT,
    LAMBDA_GOLD,
    LAMBDA_OBSERVED,
    LAMBDA_QUARANTINE,
    LAMBDA_SILVER,
    QUARANTINE,
    REPORTS,
    SILVER,
)
from data_engineering.gold.build_gold import build_gold
from data_engineering.silver.build_silver import build_silver
from data_engineering.streaming.ingest_kafka import (
    KAFKA_PACKAGE,
    process_kafka_available,
)

EXPECTED_PATH = (
    Path(__file__).resolve().parents[1] / "ops" / "lambda_scenario" / "expected.json"
)
SOURCE_FILE = "lambda-demo.xlsx"
SOURCE_SHEET = "demo"
BATCH_INGESTED_AT = "2026-12-06 00:40:00"
CONNECTOR_NAME = "smartcommerce-transactions-raw"
HISTORICAL_TABLES = (BRONZE_BATCH, SILVER, QUARANTINE, GOLD_FACT)


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def redact(text: str) -> str:
    password = os.environ.get("SMARTCOMMERCE_POSTGRES_PASSWORD", "")
    if password:
        text = text.replace(password, "***")
    return text


def _sql_literal(value):
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    escaped = str(value).replace("'", "''")
    return f"'{escaped}'"


def _event(
    row_number: int,
    event_id: str,
    invoice,
    quantity,
    price,
    customer,
    event_timestamp: str,
) -> dict:
    return {
        "event_id": event_id,
        "event_timestamp": event_timestamp,
        "source_file": SOURCE_FILE,
        "source_sheet": SOURCE_SHEET,
        "source_row_number": row_number,
        "excel_row_number": row_number + 1,
        "source_row_id": source_row_id(SOURCE_FILE, SOURCE_SHEET, row_number),
        "invoice": invoice,
        "stock_code": "SKU",
        "description": "Demo line",
        "quantity": quantity,
        "invoice_date": "2011-03-01 10:00:00",
        "price": price,
        "customer_id": customer,
        "country": "France",
    }


def first_wave() -> list[dict]:
    return [
        _event(5, "demo-new", "S-500", 2, 1.5, "7", "2026-12-06T01:00:00Z"),
        _event(6, "demo-return", "S-600", -4, 2.0, "7", "2026-12-06T01:01:00Z"),
        _event(7, "demo-bad-invoice", None, 1, 1.0, "7", "2026-12-06T01:02:00Z"),
        _event(8, "demo-bad-price", "S-800", 1, None, "7", "2026-12-06T01:03:00Z"),
        _event(1, "demo-replay-historical", "CHANGED", 99, 9.0, "42", "2026-12-06T01:04:00Z"),
    ]


def second_wave() -> list[dict]:
    return [
        _event(5, "demo-replay-new", "S-500", 8, 1.5, "7", "2026-12-06T01:05:00Z"),
        _event(9, "demo-after-restart", "S-900", 1, 3.0, "7", "2026-12-06T01:06:00Z"),
    ]


def psql(sql: str) -> None:
    container = _env("SMARTCOMMERCE_POSTGRES_CONTAINER", "sc-salma-postgres")
    user = _env("SMARTCOMMERCE_POSTGRES_USER", "smartcommerce")
    database = _env("SMARTCOMMERCE_POSTGRES_DB", "smartcommerce")
    completed = subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            user,
            "-d",
            database,
        ],
        input=sql,
        text=True,
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError(redact(completed.stderr or completed.stdout))


def insert_events(events: list[dict]) -> None:
    columns = [
        "event_id",
        "event_timestamp",
        "source_file",
        "source_sheet",
        "source_row_number",
        "excel_row_number",
        "source_row_id",
        "invoice",
        "stock_code",
        "description",
        "quantity",
        "invoice_date",
        "price",
        "customer_id",
        "country",
    ]
    values = []
    for event in events:
        literals = ", ".join(_sql_literal(event[column]) for column in columns)
        values.append(f"({literals})")
    column_list = ", ".join(columns)
    statement = (
        f"INSERT INTO raw ({column_list}) VALUES\n" + ",\n".join(values) + ";\n"
    )
    psql(statement)


def _http_json(url: str, payload: dict | None = None, method: str | None = None):
    data = None
    headers = {}
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(request, timeout=20) as response:
        body = response.read().decode("utf-8")
        return response.status, json.loads(body) if body else {}


def wait_for_connect(base: str) -> dict:
    deadline = time.time() + 180
    last_error = "not started"
    while time.time() < deadline:
        try:
            status, plugins = _http_json(f"{base}/connector-plugins")
            if status == 200:
                return {"plugins": plugins}
        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_error = redact(str(exc))
        time.sleep(2)
    raise TimeoutError(f"Kafka Connect REST did not answer: {last_error}")


def register_connector(base: str) -> dict:
    password = os.environ["SMARTCOMMERCE_POSTGRES_PASSWORD"]
    user = _env("SMARTCOMMERCE_POSTGRES_USER", "smartcommerce")
    database = _env("SMARTCOMMERCE_POSTGRES_DB", "smartcommerce")
    topic = _env("SMARTCOMMERCE_KAFKA_TOPIC", "smartcommerce.transactions.raw")
    config = {
        "connector.class": "io.confluent.connect.jdbc.JdbcSourceConnector",
        "tasks.max": "1",
        "connection.url": f"jdbc:postgresql://postgres:5432/{database}",
        "connection.user": user,
        "connection.password": password,
        "mode": "incrementing",
        "incrementing.column.name": "event_seq",
        "schema.pattern": "public",
        "table.whitelist": "raw",
        "topic.prefix": "smartcommerce.transactions.",
        "poll.interval.ms": "1000",
        "validate.non.null": "false",
        "numeric.mapping": "best_fit",
        "quote.sql.identifiers": "always",
        "db.timezone": "UTC",
        "transforms": "route",
        "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.route.regex": ".*",
        "transforms.route.replacement": topic,
    }
    _http_json(
        f"{base}/connectors/{CONNECTOR_NAME}/config",
        config,
        method="PUT",
    )
    deadline = time.time() + 90
    last = {}
    while time.time() < deadline:
        try:
            _, last = _http_json(f"{base}/connectors/{CONNECTOR_NAME}/status")
        except urllib.error.URLError as exc:
            last = {"error": redact(str(exc))}
            time.sleep(2)
            continue
        state = last.get("connector", {}).get("state")
        tasks = last.get("tasks") or []
        task_state = tasks[0]["state"] if tasks else None
        if state == "RUNNING" and task_state == "RUNNING":
            return last
        if state == "FAILED" or task_state == "FAILED":
            raise RuntimeError(redact(json.dumps(last)))
        time.sleep(2)
    raise TimeoutError(redact(json.dumps(last)))


def _delta_count(spark, path: Path):
    if not (path / "_delta_log").is_dir():
        return None
    return int(spark.read.format("delta").load(str(path)).count())


def _reset_demo_dirs() -> None:
    for path in (
        LAMBDA_BRONZE_BATCH,
        LAMBDA_BRONZE_STREAM,
        LAMBDA_SILVER,
        LAMBDA_QUARANTINE,
        LAMBDA_GOLD,
        LAMBDA_CHECKPOINT,
    ):
        if path.exists():
            shutil.rmtree(path)
        path.parent.mkdir(parents=True, exist_ok=True)


def _land_batch(spark, work: Path) -> None:
    rows = [
        {
            "Invoice": "H-100",
            "StockCode": "SKU",
            "Description": "Demo line",
            "Quantity": 4,
            "InvoiceDate": pd.Timestamp("2011-03-01 10:00:00"),
            "Price": 1.5,
            "Customer ID": "42",
            "Country": "France",
        },
        {
            "Invoice": "H-200",
            "StockCode": "SKU",
            "Description": "Demo line",
            "Quantity": 1,
            "InvoiceDate": pd.Timestamp("2011-03-01 10:00:00"),
            "Price": 2.0,
            "Customer ID": "42",
            "Country": "France",
        },
        {
            "Invoice": "C-300",
            "StockCode": "SKU",
            "Description": "Demo line",
            "Quantity": -1,
            "InvoiceDate": pd.Timestamp("2011-03-01 10:00:00"),
            "Price": 2.0,
            "Customer ID": "42",
            "Country": "France",
        },
        {
            "Invoice": "H-400",
            "StockCode": "SKU",
            "Description": "Demo line",
            "Quantity": 1,
            "InvoiceDate": pd.Timestamp("2011-03-01 10:00:00"),
            "Price": 3.0,
            "Customer ID": None,
            "Country": "France",
        },
    ]
    frame = prepare_sheet(pd.DataFrame(rows), SOURCE_FILE, SOURCE_SHEET)
    parquet = work / "batch.parquet"
    write_staging_parquet(frame, parquet)
    ingest_parquet(
        spark,
        parquet,
        LAMBDA_BRONZE_BATCH,
        "lambda-demo-batch",
        BATCH_INGESTED_AT,
    )


def _wait_for_count(spark, expected: int, bootstrap: str, topic: str, label: str) -> int:
    deadline = time.time() + 150
    observed = 0
    attempt = 0
    while time.time() < deadline:
        attempt += 1
        process_kafka_available(
            spark,
            bootstrap,
            topic,
            LAMBDA_BRONZE_STREAM,
            LAMBDA_CHECKPOINT,
            query_name=f"{label}-{attempt}",
        )
        observed = _delta_count(spark, LAMBDA_BRONZE_STREAM) or 0
        if observed == expected:
            return observed
        if observed > expected:
            raise RuntimeError(
                f"{label}: Bronze stream has {observed} rows, expected {expected}"
            )
        time.sleep(2)
    raise TimeoutError(f"{label}: expected {expected} stream rows, observed {observed}")


def _image_architectures() -> dict:
    images = [
        "postgres:16-alpine",
        "apache/kafka:3.9.1",
        "smartcommerce-salma-connect:7.8.0",
    ]
    found = {}
    for image in images:
        completed = subprocess.run(
            ["docker", "image", "inspect", image, "--format", "{{.Os}}/{{.Architecture}}"],
            text=True,
            capture_output=True,
            check=False,
        )
        found[image] = (
            completed.stdout.strip()
            if completed.returncode == 0
            else redact(completed.stderr.strip())
        )
    return found


def _manifest_platforms(image: str) -> list[str]:
    completed = subprocess.run(
        ["docker", "manifest", "inspect", image],
        text=True,
        capture_output=True,
        check=False,
    )
    if completed.returncode != 0:
        return [redact(completed.stderr.strip())]
    payload = json.loads(completed.stdout)
    return sorted(
        {
            f"{item['platform']['os']}/{item['platform']['architecture']}"
            for item in payload.get("manifests", [])
            if item.get("platform", {}).get("architecture") not in {None, "unknown"}
        }
    )


def _flag_count(frame, column: str, flag: str) -> int:
    return int(frame.filter(F.array_contains(F.col(column), flag)).count())


def _one_int(frame, column: str):
    values = [row[0] for row in frame.select(column).collect()]
    if len(values) != 1:
        return values
    value = values[0]
    if isinstance(value, bool):
        return int(value)
    return int(value)


def run() -> dict:
    if "SMARTCOMMERCE_POSTGRES_PASSWORD" not in os.environ:
        raise RuntimeError("SMARTCOMMERCE_POSTGRES_PASSWORD is not set")
    expected = json.loads(EXPECTED_PATH.read_text(encoding="utf-8"))
    base = _env("SMARTCOMMERCE_CONNECT_URL", "http://localhost:8083").rstrip("/")
    bootstrap = _env("SMARTCOMMERCE_KAFKA_BOOTSTRAP", "localhost:9092")
    topic = _env("SMARTCOMMERCE_KAFKA_TOPIC", "smartcommerce.transactions.raw")

    from data_engineering.common.spark_session import build_spark

    spark = build_spark(
        "smartcommerce-lambda-demo",
        warehouse_dir=LAMBDA_BRONZE_BATCH.parent / "spark",
        extra_packages=[KAFKA_PACKAGE],
    )
    try:
        historical_before = {str(path): _delta_count(spark, path) for path in HISTORICAL_TABLES}
        _reset_demo_dirs()
        work = LAMBDA_BRONZE_BATCH.parent / "work"
        work.mkdir(parents=True, exist_ok=True)
        _land_batch(spark, work)
        bronze_batch_rows = _delta_count(spark, LAMBDA_BRONZE_BATCH)

        plugins_body = wait_for_connect(base)
        plugin_classes = {
            item.get("class")
            for item in plugins_body["plugins"]
            if isinstance(item, dict)
        }
        connector_status = register_connector(base)
        insert_events(first_wave())
        after_first = _wait_for_count(spark, 5, bootstrap, topic, "first-wave")
        restart_rows = process_kafka_available(
            spark,
            bootstrap,
            topic,
            LAMBDA_BRONZE_STREAM,
            LAMBDA_CHECKPOINT,
            query_name="restart-after-first",
        )
        after_restart = _delta_count(spark, LAMBDA_BRONZE_STREAM)

        insert_events(second_wave())
        final_rows = _wait_for_count(spark, 7, bootstrap, topic, "second-wave")
        second_restart_rows = process_kafka_available(
            spark,
            bootstrap,
            topic,
            LAMBDA_BRONZE_STREAM,
            LAMBDA_CHECKPOINT,
            query_name="restart-after-second",
        )
        after_second_restart = _delta_count(spark, LAMBDA_BRONZE_STREAM)
        bronze_batch_after = _delta_count(spark, LAMBDA_BRONZE_BATCH)

        gx_path = REPORTS / "ops" / "lambda_scenario_gx.json"
        silver_result = build_silver(
            spark,
            LAMBDA_BRONZE_BATCH,
            LAMBDA_BRONZE_STREAM,
            LAMBDA_SILVER,
            LAMBDA_QUARANTINE,
            gx_path,
        )
        gold_rows = build_gold(spark, LAMBDA_SILVER, LAMBDA_GOLD)
        silver_again = build_silver(
            spark,
            LAMBDA_BRONZE_BATCH,
            LAMBDA_BRONZE_STREAM,
            LAMBDA_SILVER,
            LAMBDA_QUARANTINE,
            gx_path,
        )
        gold_again = build_gold(spark, LAMBDA_SILVER, LAMBDA_GOLD)

        stream = spark.read.format("delta").load(str(LAMBDA_BRONZE_STREAM))
        gold = spark.read.format("delta").load(str(LAMBDA_GOLD))
        quarantine = spark.read.format("delta").load(str(LAMBDA_QUARANTINE))
        historical = gold.filter(F.col("source_row_number") == 1)
        new_stream = gold.filter(F.col("source_row_number") == 5)
        sample_rows = [
            row[0]
            for row in stream.orderBy("_kafka_offset").select("_kafka_value").limit(1).collect()
        ]
        topics = sorted(
            {row[0] for row in stream.select("_kafka_topic").distinct().collect()}
        )
        historical_after = {str(path): _delta_count(spark, path) for path in HISTORICAL_TABLES}
        checks = {
            "bronze_batch_rows": bronze_batch_rows,
            "bronze_stream_rows_after_first_wave": after_first,
            "bronze_stream_rows_after_restart": after_restart,
            "restart_num_input_rows": restart_rows,
            "bronze_stream_rows_final": final_rows,
            "bronze_stream_rows_after_second_restart": after_second_restart,
            "second_restart_num_input_rows": second_restart_rows,
            "bronze_batch_rows_after_stream": bronze_batch_after,
            "reconciled_rows": silver_result["reconciled_rows"],
            "silver_rows": silver_result["silver_rows"],
            "quarantine_rows": silver_result["quarantine_rows"],
            "gold_rows": int(gold_rows),
            "gold_rows_after_second_build": int(gold_again),
            "quarantine_rows_after_second_build": silver_again["quarantine_rows"],
            "historical_replay_quantity": _one_int(historical, "quantity"),
            "historical_replay_invoice": historical.select("invoice").collect()[0][0],
            "historical_replay_seen_in_batch": _one_int(historical, "seen_in_batch"),
            "historical_replay_seen_in_stream": _one_int(historical, "seen_in_stream"),
            "historical_replay_bronze_event_count": _one_int(
                historical, "bronze_event_count"
            ),
            "new_stream_row_quantity": _one_int(new_stream, "quantity"),
            "new_stream_row_bronze_event_count": _one_int(
                new_stream, "bronze_event_count"
            ),
            "cancellation_in_gold": int(gold.filter(F.col("invoice") == "C-300").count()),
            "unknown_customer_in_gold": int(
                gold.filter(F.col("customer_id_missing") == True).count()  # noqa: E712
            ),
            "return_without_marker_in_gold": int(
                gold.filter(F.col("invoice") == "S-600").count()
            ),
            "invalid_invoice_in_quarantine": _flag_count(
                quarantine, "hard_failures", "invoice_missing"
            ),
            "invalid_price_in_quarantine": _flag_count(
                quarantine, "hard_failures", "price_missing"
            ),
            "invalid_invoice_still_in_bronze": int(
                stream.filter(
                    (F.col("_source_row_number") == 7) & F.col("Invoice").isNull()
                ).count()
            ),
            "invalid_price_still_in_bronze": int(
                stream.filter(
                    (F.col("_source_row_number") == 8) & F.col("Price").isNull()
                ).count()
            ),
            "distinct_kafka_offsets": int(
                stream.select("_kafka_topic", "_kafka_partition", "_kafka_offset")
                .dropDuplicates()
                .count()
            ),
            "gx_accepted_success": bool(silver_result["gx_accepted_success"]),
            "gx_reconciled_success": bool(silver_result["gx_reconciled_success"]),
        }
        mismatches = {
            key: {"expected": expected["checks"][key], "observed": checks[key]}
            for key in expected["checks"]
            if checks.get(key) != expected["checks"][key]
        }
        observed_topic = topics[0] if len(topics) == 1 else topics
        if observed_topic != expected["topic"]:
            mismatches["topic"] = {
                "expected": expected["topic"],
                "observed": observed_topic,
            }
        if historical_before != historical_after:
            mismatches["historical_tables"] = {
                "expected": historical_before,
                "observed": historical_after,
            }
        return {
            "scenario": expected["scenario"],
            "topic": observed_topic,
            "checks": checks,
            "mismatches": mismatches,
            "evidence": {
                "connector_state": connector_status.get("connector", {}).get("state"),
                "task_state": (connector_status.get("tasks") or [{}])[0].get("state"),
                "jdbc_plugin_present": (
                    "io.confluent.connect.jdbc.JdbcSourceConnector" in plugin_classes
                ),
                "executed_image_os_arch": _image_architectures(),
                "manifest_platforms": {
                    "postgres:16-alpine": _manifest_platforms("postgres:16-alpine"),
                    "apache/kafka:3.9.1": _manifest_platforms("apache/kafka:3.9.1"),
                    "confluentinc/cp-kafka-connect:7.8.0": _manifest_platforms(
                        "confluentinc/cp-kafka-connect:7.8.0"
                    ),
                },
                "sample_kafka_value": sample_rows[0] if sample_rows else None,
                "checkpoint_offsets_present": (LAMBDA_CHECKPOINT / "offsets").is_dir(),
                "historical_counts_before": historical_before,
                "historical_counts_after": historical_after,
                "historical_tables_unchanged": historical_before == historical_after,
                "gx_report": str(gx_path),
            },
        }
    finally:
        spark.stop()


def write_observed(payload: dict) -> None:
    LAMBDA_OBSERVED.parent.mkdir(parents=True, exist_ok=True)
    LAMBDA_OBSERVED.write_text(
        json.dumps(payload, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def main() -> int:
    try:
        payload = run()
    except Exception as exc:
        write_observed(
            {
                "scenario": "lambda-demo-v1",
                "error": redact(str(exc)),
                "checks": None,
                "mismatches": {"run": redact(str(exc))},
            }
        )
        print(redact(str(exc)))
        return 1
    write_observed(payload)
    print(
        json.dumps(
            {"mismatches": payload["mismatches"], "topic": payload["topic"]},
            sort_keys=True,
        )
    )
    return 0 if not payload["mismatches"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
