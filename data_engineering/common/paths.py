from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]

DATA_RAW = ROOT / "data" / "raw"
SOURCE_XLSX = DATA_RAW / "online_retail_II.xlsx"
SOURCE_FILE_NAME = "online_retail_II.xlsx"

STAGING_PARQUET = ROOT / "data" / "staging" / "online_retail.parquet"
DELTA_ROOT = ROOT / "data" / "delta"
BRONZE_BATCH = DELTA_ROOT / "bronze" / "retail_batch"
BRONZE_STREAM = DELTA_ROOT / "bronze" / "retail_stream"
SILVER = DELTA_ROOT / "silver" / "retail_lines"
QUARANTINE = DELTA_ROOT / "silver" / "retail_quarantine"
GOLD_FACT = DELTA_ROOT / "gold" / "fact_order_line"

STREAM_CHECKPOINT = ROOT / "data" / "checkpoints" / "retail_stream"
STREAM_INBOX = ROOT / "data" / "stream_inbox"
KAFKA_CHECKPOINT = ROOT / "data" / "checkpoints" / "retail_kafka"

# Isolated from the historical million-row lake. The Lambda demo writes here.
LAMBDA_DEMO_ROOT = DELTA_ROOT / "demo" / "lambda"
LAMBDA_BRONZE_BATCH = LAMBDA_DEMO_ROOT / "bronze_batch"
LAMBDA_BRONZE_STREAM = LAMBDA_DEMO_ROOT / "bronze_stream"
LAMBDA_SILVER = LAMBDA_DEMO_ROOT / "silver"
LAMBDA_QUARANTINE = LAMBDA_DEMO_ROOT / "quarantine"
LAMBDA_GOLD = LAMBDA_DEMO_ROOT / "gold"
LAMBDA_CHECKPOINT = ROOT / "data" / "checkpoints" / "lambda_demo"

REPORTS = ROOT / "reports"
AUDIT_SUMMARY = REPORTS / "audit" / "audit_summary.json"
AUDIT_MISSING = REPORTS / "audit" / "missing_values.csv"
ANOMALY_PROFILE = REPORTS / "audit" / "anomaly_profile.json"
GX_REPORT = REPORTS / "quality" / "gx_silver_entry.json"
METRICS_REPORT = REPORTS / "ops" / "pipeline_metrics.json"
LAMBDA_OBSERVED = REPORTS / "ops" / "lambda_scenario_observed.json"

JAVA_HOME_DEFAULT = Path(
    "/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home"
)
