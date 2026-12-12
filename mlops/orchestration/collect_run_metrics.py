"""Collect aggregate Delta metrics from isolated run paths.

Reuses Salma ``collect_metrics`` / ``write_metrics`` without changing the
historical default paths in ``data_engineering.ops.publish_metrics``.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from data_engineering.ops.publish_metrics import collect_metrics, write_metrics


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--bronze-batch", type=Path, required=True)
    parser.add_argument("--bronze-stream", type=Path, required=True)
    parser.add_argument("--silver", type=Path, required=True)
    parser.add_argument("--quarantine", type=Path, required=True)
    parser.add_argument("--gold", type=Path, required=True)
    args = parser.parse_args(argv)

    if args.output.resolve().as_posix().endswith("reports/ops/pipeline_metrics.json"):
        raise SystemExit("Refuse to overwrite versioned reports/ops/pipeline_metrics.json")

    from data_engineering.common.spark_session import build_spark

    spark = build_spark("smartcommerce-run-metrics")
    try:
        metrics = collect_metrics(
            spark,
            {
                "bronze_batch_rows": args.bronze_batch,
                "bronze_stream_rows": args.bronze_stream,
                "silver_rows": args.silver,
                "quarantine_rows": args.quarantine,
                "gold_fact_rows": args.gold,
            },
        )
    finally:
        spark.stop()
    write_metrics(metrics, args.output)
    print(json.dumps({"output": str(args.output), "grain": metrics.get("grain")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
