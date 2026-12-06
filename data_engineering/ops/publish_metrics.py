import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import functions as F

from data_engineering.common.paths import (
    BRONZE_BATCH,
    BRONZE_STREAM,
    GOLD_FACT,
    METRICS_REPORT,
    QUARANTINE,
    SILVER,
)


def _count(spark, path: Path) -> int | None:
    if not (path / "_delta_log").is_dir():
        return None
    return spark.read.format("delta").load(str(path)).count()


def collect_metrics(spark, paths: dict[str, Path]) -> dict:
    metrics = {
        "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "grain": "aggregate_counts_only",
    }
    for name, path in paths.items():
        metrics[name] = _count(spark, path)
    if metrics.get("silver_rows") is not None and (paths["silver_rows"] / "_delta_log").is_dir():
        silver = spark.read.format("delta").load(str(paths["silver_rows"]))
        both = silver.filter(
            (F.col("seen_in_batch") == 1) & (F.col("seen_in_stream") == 1)
        ).count()
        metrics["rows_observed_on_both_paths"] = both
        metrics["silver_rows_with_customer_id_missing"] = silver.filter(
            F.col("customer_id_missing") == True  # noqa: E712
        ).count()
        metrics["silver_cancellation_candidates"] = silver.filter(
            F.col("is_cancellation_candidate") == True  # noqa: E712
        ).count()
    else:
        metrics["rows_observed_on_both_paths"] = None
        metrics["silver_rows_with_customer_id_missing"] = None
        metrics["silver_cancellation_candidates"] = None
    return metrics


def write_metrics(metrics: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(metrics, indent=4), encoding="utf-8")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Write aggregate pipeline metrics")
    parser.add_argument("--output", type=Path, default=METRICS_REPORT)
    args = parser.parse_args(argv)

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-metrics")
    try:
        metrics = collect_metrics(
            spark,
            {
                "bronze_batch_rows": BRONZE_BATCH,
                "bronze_stream_rows": BRONZE_STREAM,
                "silver_rows": SILVER,
                "quarantine_rows": QUARANTINE,
                "gold_fact_rows": GOLD_FACT,
            },
        )
    finally:
        spark.stop()
    write_metrics(metrics, args.output)
    print(metrics)


if __name__ == "__main__":
    main()
