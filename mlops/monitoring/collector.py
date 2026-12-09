"""Periodic / one-shot streaming health collector orchestration.

Future runtime command (do not run against live services in offline sessions):

  python -m mlops.monitoring.collector --interval-seconds 15 --max-iterations 10

Does not launch Spark, does not scan the lakehouse, does not mutate Connect.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from typing import Any, Callable

from mlops.monitoring.collect_streaming_health import (
    DEFAULT_CONNECTOR_NAME,
    DEFAULT_CONNECT_URL,
    DEFAULT_KAFKA_BOOTSTRAP,
    DEFAULT_SOURCE_ID,
    DEFAULT_TIMEOUT_SECONDS,
    CollectionError,
    StreamingHealthObservation,
    collect_observation,
)


class CollectorConfigError(ValueError):
    """Invalid collector scheduling parameters."""


class _StopRequested(Exception):
    """Internal stop signal for controlled shutdown."""


def validate_schedule(interval_seconds: float, timeout_seconds: float) -> None:
    if interval_seconds <= 0:
        raise CollectorConfigError("interval_seconds must be > 0")
    if timeout_seconds <= 0:
        raise CollectorConfigError("timeout_seconds must be > 0")
    if timeout_seconds >= interval_seconds:
        raise CollectorConfigError(
            "timeout_seconds must be strictly less than interval_seconds "
            f"(got timeout={timeout_seconds}, interval={interval_seconds})"
        )


def run_collector(
    *,
    interval_seconds: float,
    max_iterations: int,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    connect_url: str = DEFAULT_CONNECT_URL,
    connector_name: str = DEFAULT_CONNECTOR_NAME,
    kafka_bootstrap: str = DEFAULT_KAFKA_BOOTSTRAP,
    source_id: str = DEFAULT_SOURCE_ID,
    publish: bool = False,
    sleep_fn: Callable[[float], None] = time.sleep,
    collect_fn: Callable[..., StreamingHealthObservation] = collect_observation,
    publish_fn: Callable[[dict[str, Any]], dict[str, Any]] | None = None,
    should_stop: Callable[[], bool] | None = None,
) -> list[dict[str, Any]]:
    """Run one or more observations.

    publish=False keeps results in-memory/stdout planning only.
    Live publish requires publish_fn and is RUNTIME VALIDATION PENDING.
    """
    validate_schedule(interval_seconds, timeout_seconds)
    if max_iterations < 1:
        raise CollectorConfigError("max_iterations must be >= 1")

    results: list[dict[str, Any]] = []
    for iteration in range(max_iterations):
        if should_stop is not None and should_stop():
            break
        try:
            obs = collect_fn(
                connect_url=connect_url,
                connector_name=connector_name,
                kafka_bootstrap=kafka_bootstrap,
                source_id=source_id,
                timeout_seconds=timeout_seconds,
            )
            payload = obs.as_dict()
            entry: dict[str, Any] = {
                "iteration": iteration + 1,
                "observation": payload,
                "publish_status": "skipped",
            }
            if publish:
                if publish_fn is None:
                    raise CollectorConfigError("publish=True requires publish_fn")
                entry["publish_status"] = publish_fn(payload).get("status", "unknown")
            results.append(entry)
        except CollectionError as exc:
            results.append(
                {
                    "iteration": iteration + 1,
                    "observation": None,
                    "publish_status": "skipped",
                    "collector_error": str(exc),
                }
            )
        if iteration + 1 >= max_iterations:
            break
        if should_stop is not None and should_stop():
            break
        sleep_fn(interval_seconds)
    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--interval-seconds", type=float, default=15.0)
    parser.add_argument("--max-iterations", type=int, default=1)
    parser.add_argument("--timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--connect-url", default=DEFAULT_CONNECT_URL)
    parser.add_argument("--connector-name", default=DEFAULT_CONNECTOR_NAME)
    parser.add_argument("--kafka-bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP)
    parser.add_argument("--source-id", default=DEFAULT_SOURCE_ID)
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish each observation to PostgreSQL (requires psycopg + schema)",
    )
    parser.add_argument(
        "--plan-only",
        action="store_true",
        help="Validate schedule parameters and exit without collecting",
    )
    args = parser.parse_args(argv)

    try:
        validate_schedule(args.interval_seconds, args.timeout_seconds)
    except CollectorConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if args.plan_only:
        print(
            json.dumps(
                {
                    "status": "plan_only",
                    "interval_seconds": args.interval_seconds,
                    "max_iterations": args.max_iterations,
                    "timeout_seconds": args.timeout_seconds,
                    "publish": args.publish,
                    "note": "No network calls performed",
                },
                indent=2,
            )
        )
        return 0

    stop = {"flag": False}

    def _handle(_signum, _frame) -> None:
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)

    publish_fn = None
    if args.publish:
        from mlops.monitoring.publish_streaming_health import (
            publish_observation,
            validate_observation,
        )

        def publish_fn(payload: dict[str, Any]) -> dict[str, Any]:
            return publish_observation(validate_observation(payload))

    results = run_collector(
        interval_seconds=args.interval_seconds,
        max_iterations=args.max_iterations,
        timeout_seconds=args.timeout_seconds,
        connect_url=args.connect_url,
        connector_name=args.connector_name,
        kafka_bootstrap=args.kafka_bootstrap,
        source_id=args.source_id,
        publish=args.publish,
        publish_fn=publish_fn,
        should_stop=lambda: stop["flag"],
    )
    print(json.dumps({"status": "completed", "results": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
