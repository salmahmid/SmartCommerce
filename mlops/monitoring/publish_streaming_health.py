"""Publish streaming health observations to monitoring.streaming_health.

Dry-run validates the observation without PostgreSQL / network.
Reuses mlops.bi.db connection helpers without modifying that module.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from typing import Any

from mlops.bi.db import (
    BiDatabaseConfigError,
    BiDriverMissingError,
    connect_bi,
    load_bi_settings,
    require_psycopg,
)
from mlops.monitoring.collect_streaming_health import StreamingHealthObservation

ALLOWED_STATUSES = frozenset(
    {
        "ok",
        "partial",
        "connect_unreachable",
        "connector_missing",
        "invalid_response",
        "timeout",
        "error",
    }
)


class StreamingHealthPublishError(ValueError):
    """Raised when observation validation or conflict detection fails."""


def _parse_ts(value: Any, *, field: str) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise StreamingHealthPublishError(f"{field} must be timezone-aware")
        return value.astimezone(timezone.utc)
    if not isinstance(value, str) or not value.strip():
        raise StreamingHealthPublishError(f"{field} must be ISO-8601 or null")
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError as exc:
        raise StreamingHealthPublishError(f"invalid {field}: {value!r}") from exc
    if parsed.tzinfo is None:
        raise StreamingHealthPublishError(f"{field} must include timezone")
    return parsed.astimezone(timezone.utc)


def validate_observation(payload: dict[str, Any]) -> dict[str, Any]:
    required = (
        "observation_id",
        "observed_at",
        "source_id",
        "collection_status",
    )
    missing = [k for k in required if k not in payload]
    if missing:
        raise StreamingHealthPublishError("missing fields: " + ", ".join(missing))

    obs_id = payload["observation_id"]
    if not isinstance(obs_id, str) or not obs_id.strip():
        raise StreamingHealthPublishError("observation_id must be a non-empty string")

    source_id = payload["source_id"]
    if not isinstance(source_id, str) or not source_id.strip():
        raise StreamingHealthPublishError("source_id must be a non-empty string")

    status = payload["collection_status"]
    if status not in ALLOWED_STATUSES:
        raise StreamingHealthPublishError(f"invalid collection_status: {status!r}")

    observed_at = _parse_ts(payload["observed_at"], field="observed_at")
    assert observed_at is not None

    def _bool(name: str) -> bool | None:
        value = payload.get(name)
        if value is None:
            return None
        if not isinstance(value, bool):
            raise StreamingHealthPublishError(f"{name} must be bool or null")
        return value

    def _int(name: str) -> int | None:
        value = payload.get(name)
        if value is None:
            return None
        if isinstance(value, bool) or not isinstance(value, int):
            raise StreamingHealthPublishError(f"{name} must be int or null")
        if value < 0:
            raise StreamingHealthPublishError(f"{name} must be non-negative or null")
        return value

    tasks_total = _int("tasks_total")
    tasks_running = _int("tasks_running")
    tasks_failed = _int("tasks_failed")
    if (
        tasks_total is not None
        and tasks_running is not None
        and tasks_failed is not None
        and tasks_running + tasks_failed > tasks_total
    ):
        raise StreamingHealthPublishError("tasks_running + tasks_failed exceeds tasks_total")

    # Never coerce unknown connector state to RUNNING.
    connector_state = payload.get("connector_state")
    if connector_state is not None and not isinstance(connector_state, str):
        raise StreamingHealthPublishError("connector_state must be string or null")

    return {
        "observation_id": obs_id.strip(),
        "observed_at": observed_at,
        "source_id": source_id.strip(),
        "kafka_bootstrap": payload.get("kafka_bootstrap"),
        "connect_url": payload.get("connect_url"),
        "kafka_tcp_reachable": _bool("kafka_tcp_reachable"),
        "kafka_protocol_healthy": _bool("kafka_protocol_healthy"),
        "connect_reachable": _bool("connect_reachable"),
        "connector_name": payload.get("connector_name"),
        "connector_state": connector_state,
        "tasks_total": tasks_total,
        "tasks_running": tasks_running,
        "tasks_failed": tasks_failed,
        "consumer_lag": _int("consumer_lag"),
        "last_ingestion_at": _parse_ts(payload.get("last_ingestion_at"), field="last_ingestion_at"),
        "collection_status": status,
        "error_code": payload.get("error_code"),
    }


def observation_from_dataclass(obs: StreamingHealthObservation) -> dict[str, Any]:
    return validate_observation(obs.as_dict())


def publish_observation(row: dict[str, Any]) -> dict[str, Any]:
    settings = load_bi_settings()
    psycopg = require_psycopg()
    dict_row = psycopg.rows.dict_row
    conn = connect_bi(settings)
    conn.row_factory = dict_row
    try:
        with conn:
            with conn.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT observation_id, collection_status, connector_state,
                           tasks_total, tasks_running, tasks_failed
                    FROM monitoring.streaming_health
                    WHERE observation_id = %s
                    """,
                    (row["observation_id"],),
                )
                existing = cursor.fetchone()
                if existing is not None:
                    for key in (
                        "collection_status",
                        "connector_state",
                        "tasks_total",
                        "tasks_running",
                        "tasks_failed",
                    ):
                        if existing.get(key) != row.get(key):
                            raise StreamingHealthPublishError(
                                f"Conflict on monitoring.streaming_health "
                                f"observation_id={row['observation_id']!r}"
                            )
                    return {
                        "status": "unchanged",
                        "observation_id": row["observation_id"],
                        "connection": settings.redacted(),
                    }
                cursor.execute(
                    """
                    INSERT INTO monitoring.streaming_health (
                        observation_id, observed_at, source_id,
                        kafka_bootstrap, connect_url,
                        kafka_tcp_reachable, kafka_protocol_healthy, connect_reachable,
                        connector_name, connector_state,
                        tasks_total, tasks_running, tasks_failed,
                        consumer_lag, last_ingestion_at,
                        collection_status, error_code
                    ) VALUES (
                        %s, %s, %s,
                        %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        %s, %s, %s,
                        %s, %s,
                        %s, %s
                    )
                    """,
                    (
                        row["observation_id"],
                        row["observed_at"],
                        row["source_id"],
                        row.get("kafka_bootstrap"),
                        row.get("connect_url"),
                        row["kafka_tcp_reachable"],
                        row["kafka_protocol_healthy"],
                        row["connect_reachable"],
                        row.get("connector_name"),
                        row.get("connector_state"),
                        row["tasks_total"],
                        row["tasks_running"],
                        row["tasks_failed"],
                        row["consumer_lag"],
                        row["last_ingestion_at"],
                        row["collection_status"],
                        row.get("error_code"),
                    ),
                )
        return {
            "status": "published",
            "observation_id": row["observation_id"],
            "connection": settings.redacted(),
        }
    finally:
        conn.close()


def format_dry_run(row: dict[str, Any]) -> str:
    lines = [
        "DRY-RUN OK — no PostgreSQL connection opened",
        f"observation_id={row['observation_id']}",
        f"observed_at={row['observed_at'].isoformat()}",
        f"source_id={row['source_id']}",
        f"collection_status={row['collection_status']}",
        f"connector_state={row.get('connector_state')}",
        f"kafka_tcp_reachable={row.get('kafka_tcp_reachable')}",
        f"kafka_protocol_healthy={row.get('kafka_protocol_healthy')}",
        f"connect_reachable={row.get('connect_reachable')}",
        f"tasks_total={row.get('tasks_total')}",
        f"tasks_running={row.get('tasks_running')}",
        f"tasks_failed={row.get('tasks_failed')}",
        f"consumer_lag={row.get('consumer_lag')}",
        "note=NULL values preserved; unknown states are not coerced to RUNNING",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--input",
        type=str,
        help="Path to a JSON observation file (from collector)",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not args.input:
        print("ERROR: --input is required", file=sys.stderr)
        return 2
    try:
        payload = json.loads(open(args.input, encoding="utf-8").read())
        if not isinstance(payload, dict):
            raise StreamingHealthPublishError("observation JSON must be an object")
        row = validate_observation(payload)
        if args.dry_run:
            print(format_dry_run(row))
            return 0
        result = publish_observation(row)
        print(json.dumps(result, default=str, indent=2))
        return 0
    except (
        StreamingHealthPublishError,
        BiDatabaseConfigError,
        BiDriverMissingError,
        OSError,
        json.JSONDecodeError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
