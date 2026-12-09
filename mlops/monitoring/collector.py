"""Periodic / one-shot streaming health collector orchestration (FIX-03).

Modes (explicit; never imply PostgreSQL writes by default):

  plan-only     — validate schedule; no network; no publish
  observe       — collect observations; print JSON; no PostgreSQL
  publish       — collect and write to BI monitoring schema (requires env + driver)

Future runtime examples (do not run against live services in offline sessions):

  python -m mlops.monitoring.collector --mode plan-only --interval-seconds 60
  python -m mlops.monitoring.collector --mode observe --interval-seconds 60 --max-iterations 1
  python -m mlops.monitoring.collector --mode publish --interval-seconds 60 --max-iterations 1

Compose profile ``collector`` defaults to observe-equivalent unless COLLECTOR_PUBLISH=true.
Does not launch Spark, does not scan the lakehouse, does not mutate Connect.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time
from typing import Any, Callable, Literal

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

CollectorMode = Literal["plan-only", "observe", "publish"]
DEFAULT_INTERVAL_SECONDS = 60.0
LIVE_BI_ENV = (
    "SMARTCOMMERCE_BI_DB_NAME",
    "SMARTCOMMERCE_BI_DB_USER",
    "SMARTCOMMERCE_BI_DB_PASSWORD",
)


class CollectorConfigError(ValueError):
    """Invalid collector scheduling parameters."""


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


def require_publish_prerequisites(environ: dict | None = None) -> list[str]:
    """Return missing BI env names for publish mode (values never returned)."""
    env = os.environ if environ is None else environ
    missing = []
    for name in LIVE_BI_ENV:
        value = env.get(name)
        if value is None or value == "":
            missing.append(name)
    return missing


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
    parser.add_argument(
        "--mode",
        choices=("plan-only", "observe", "publish"),
        default=None,
        help="Explicit collector mode (preferred over --plan-only/--publish flags)",
    )
    parser.add_argument("--interval-seconds", type=float, default=DEFAULT_INTERVAL_SECONDS)
    parser.add_argument("--max-iterations", type=int, default=1)
    parser.add_argument("--timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--connect-url", default=DEFAULT_CONNECT_URL)
    parser.add_argument("--connector-name", default=DEFAULT_CONNECTOR_NAME)
    parser.add_argument("--kafka-bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP)
    parser.add_argument("--source-id", default=DEFAULT_SOURCE_ID)
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Deprecated alias for --mode publish",
    )
    parser.add_argument(
        "--plan-only",
        action="store_true",
        help="Deprecated alias for --mode plan-only",
    )
    args = parser.parse_args(argv)

    mode: CollectorMode
    if args.mode is not None:
        mode = args.mode  # type: ignore[assignment]
    elif args.plan_only:
        mode = "plan-only"
    elif args.publish:
        mode = "publish"
    else:
        mode = "observe"

    try:
        validate_schedule(args.interval_seconds, args.timeout_seconds)
    except CollectorConfigError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2

    if mode == "plan-only":
        print(
            json.dumps(
                {
                    "status": "plan_only",
                    "mode": mode,
                    "writes_postgres": False,
                    "interval_seconds": args.interval_seconds,
                    "max_iterations": args.max_iterations,
                    "timeout_seconds": args.timeout_seconds,
                    "note": "No network calls performed; publication remains opt-in",
                },
                indent=2,
            )
        )
        return 0

    if mode == "publish":
        missing = require_publish_prerequisites()
        if missing:
            print(
                "ERROR: publish mode missing BI env: " + ", ".join(missing),
                file=sys.stderr,
            )
            return 2
        try:
            import psycopg  # noqa: F401
        except ImportError:
            print(
                "ERROR: publish mode requires psycopg (v3) — driver not installed",
                file=sys.stderr,
            )
            return 2

    stop = {"flag": False}

    def _handle(_signum, _frame) -> None:
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)

    publish_fn = None
    do_publish = mode == "publish"
    if do_publish:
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
        publish=do_publish,
        publish_fn=publish_fn,
        should_stop=lambda: stop["flag"],
    )
    print(
        json.dumps(
            {
                "status": "completed",
                "mode": mode,
                "writes_postgres": do_publish,
                "results": results,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
