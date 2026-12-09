"""Read-only Kafka Connect / Kafka TCP health collector (stdlib only).

Does not restart connectors, does not fetch JDBC configs, does not write to Kafka.
No Kafka Python client is assumed (kafka/confluent_kafka absent in current .venv).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import socket
import sys
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

DEFAULT_CONNECTOR_NAME = "smartcommerce-transactions-raw"
DEFAULT_CONNECT_URL = "http://127.0.0.1:8083"
DEFAULT_KAFKA_BOOTSTRAP = "127.0.0.1:9092"
DEFAULT_SOURCE_ID = "smartcommerce-local"
DEFAULT_TIMEOUT_SECONDS = 5.0

KNOWN_CONNECTOR_STATES = frozenset(
    {"RUNNING", "FAILED", "PAUSED", "UNASSIGNED", "RESTARTING"}
)


class CollectionError(RuntimeError):
    """Raised for invalid collector configuration (not for remote outages)."""


@dataclass(frozen=True)
class StreamingHealthObservation:
    observation_id: str
    observed_at: datetime
    source_id: str
    kafka_bootstrap: str
    connect_url: str
    kafka_tcp_reachable: bool | None
    kafka_protocol_healthy: bool | None
    connect_reachable: bool | None
    connector_name: str
    connector_state: str | None
    tasks_total: int | None
    tasks_running: int | None
    tasks_failed: int | None
    consumer_lag: int | None
    last_ingestion_at: datetime | None
    collection_status: str
    error_code: str | None

    def as_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        payload["observed_at"] = self.observed_at.astimezone(timezone.utc).isoformat().replace(
            "+00:00", "Z"
        )
        if self.last_ingestion_at is not None:
            payload["last_ingestion_at"] = (
                self.last_ingestion_at.astimezone(timezone.utc)
                .isoformat()
                .replace("+00:00", "Z")
            )
        return payload


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def make_observation_id(source_id: str, observed_at: datetime) -> str:
    stamp = observed_at.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    digest = hashlib.sha256(f"{source_id}|{stamp}".encode("utf-8")).hexdigest()[:16]
    return f"sh-{stamp}-{digest}"


def parse_bootstrap(bootstrap: str) -> tuple[str, int]:
    host_port = bootstrap.split(",")[0].strip()
    if "://" in host_port:
        raise CollectionError(f"kafka bootstrap must be host:port, got {bootstrap!r}")
    if ":" not in host_port:
        raise CollectionError(f"kafka bootstrap missing port: {bootstrap!r}")
    host, port_s = host_port.rsplit(":", 1)
    try:
        port = int(port_s)
    except ValueError as exc:
        raise CollectionError(f"invalid kafka bootstrap port in {bootstrap!r}") from exc
    if not host or port <= 0:
        raise CollectionError(f"invalid kafka bootstrap: {bootstrap!r}")
    return host, port


def check_tcp_reachable(host: str, port: int, timeout: float) -> bool:
    """TCP-only probe. Must never be labeled as Kafka protocol health."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _http_get_json(url: str, timeout: float) -> tuple[int | None, Any, str | None]:
    """Return (http_status, parsed_json_or_None, error_code)."""
    req = urllib.request.Request(url, method="GET", headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, None, f"http_{exc.code}"
    except TimeoutError:
        return None, None, "timeout"
    except urllib.error.URLError as exc:
        reason = getattr(exc, "reason", exc)
        if isinstance(reason, TimeoutError) or "timed out" in str(reason).lower():
            return None, None, "timeout"
        return None, None, "network_error"
    except OSError:
        return None, None, "network_error"

    try:
        text = raw.decode("utf-8")
        payload = json.loads(text)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return status, None, "invalid_json"
    return status, payload, None


def parse_connector_status(payload: Any) -> tuple[str | None, int, int, int, str | None]:
    """Parse Connect GET /connectors/{name}/status body.

    Expected shape (Confluent REST API):
      {"name": "...", "connector": {"state": "RUNNING", ...}, "tasks": [{"id":0,"state":"RUNNING"}, ...]}
    """
    if not isinstance(payload, dict):
        return None, 0, 0, 0, "invalid_response"
    connector = payload.get("connector") or {}
    if not isinstance(connector, dict):
        return None, 0, 0, 0, "invalid_response"
    state = connector.get("state")
    if state is not None and not isinstance(state, str):
        return None, 0, 0, 0, "invalid_response"
    tasks = payload.get("tasks") or []
    if not isinstance(tasks, list):
        return None, 0, 0, 0, "invalid_response"
    total = len(tasks)
    running = 0
    failed = 0
    for task in tasks:
        if not isinstance(task, dict):
            return None, 0, 0, 0, "invalid_response"
        tstate = task.get("state")
        if tstate == "RUNNING":
            running += 1
        elif tstate == "FAILED":
            failed += 1
    return state, total, running, failed, None


def collect_observation(
    *,
    connect_url: str = DEFAULT_CONNECT_URL,
    connector_name: str = DEFAULT_CONNECTOR_NAME,
    kafka_bootstrap: str = DEFAULT_KAFKA_BOOTSTRAP,
    source_id: str = DEFAULT_SOURCE_ID,
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
    observed_at: datetime | None = None,
) -> StreamingHealthObservation:
    if timeout_seconds <= 0:
        raise CollectionError("timeout_seconds must be > 0")
    if not connector_name.strip():
        raise CollectionError("connector_name is required")
    if not source_id.strip():
        raise CollectionError("source_id is required")

    base = connect_url.rstrip("/")
    parsed = urlparse(base)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise CollectionError(f"invalid connect_url: {connect_url!r}")

    now = observed_at or utc_now()
    if now.tzinfo is None:
        raise CollectionError("observed_at must be timezone-aware UTC")
    now = now.astimezone(timezone.utc)

    host, port = parse_bootstrap(kafka_bootstrap)
    kafka_tcp = check_tcp_reachable(host, port, timeout_seconds)
    # No kafka client installed — protocol health stays unknown.
    kafka_protocol: bool | None = None

    root_status, _, root_err = _http_get_json(base + "/", timeout_seconds)
    connect_reachable: bool | None
    if root_err == "timeout":
        connect_reachable = False
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=connect_reachable,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="timeout",
            error_code="connect_timeout",
        )
    if root_status is None or root_err is not None:
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=False,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="connect_unreachable",
            error_code=root_err or "connect_unreachable",
        )

    connect_reachable = True
    status_url = f"{base}/connectors/{connector_name}/status"
    http_status, body, err = _http_get_json(status_url, timeout_seconds)
    if err == "timeout":
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=True,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="timeout",
            error_code="connector_status_timeout",
        )
    if http_status == 404:
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=True,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="connector_missing",
            error_code="connector_not_found",
        )
    if err == "invalid_json" or body is None:
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=True,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="invalid_response",
            error_code=err or f"http_{http_status}",
        )
    if http_status is None or http_status >= 400:
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=True,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="error",
            error_code=err or f"http_{http_status}",
        )

    state, total, running, failed, parse_err = parse_connector_status(body)
    if parse_err:
        return StreamingHealthObservation(
            observation_id=make_observation_id(source_id, now),
            observed_at=now,
            source_id=source_id,
            kafka_bootstrap=kafka_bootstrap,
            connect_url=base,
            kafka_tcp_reachable=kafka_tcp,
            kafka_protocol_healthy=kafka_protocol,
            connect_reachable=True,
            connector_name=connector_name,
            connector_state=None,
            tasks_total=None,
            tasks_running=None,
            tasks_failed=None,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="invalid_response",
            error_code=parse_err,
        )

    status = "ok"
    if state != "RUNNING" or failed > 0:
        status = "partial"

    return StreamingHealthObservation(
        observation_id=make_observation_id(source_id, now),
        observed_at=now,
        source_id=source_id,
        kafka_bootstrap=kafka_bootstrap,
        connect_url=base,
        kafka_tcp_reachable=kafka_tcp,
        kafka_protocol_healthy=kafka_protocol,
        connect_reachable=True,
        connector_name=connector_name,
        connector_state=state,
        tasks_total=total,
        tasks_running=running,
        tasks_failed=failed,
        consumer_lag=None,  # Spark checkpoint lag not measurable here
        last_ingestion_at=None,  # would require lakehouse/Spark progress — not scanned
        collection_status=status,
        error_code=None,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--connect-url", default=DEFAULT_CONNECT_URL)
    parser.add_argument("--connector-name", default=DEFAULT_CONNECTOR_NAME)
    parser.add_argument("--kafka-bootstrap", default=DEFAULT_KAFKA_BOOTSTRAP)
    parser.add_argument("--source-id", default=DEFAULT_SOURCE_ID)
    parser.add_argument("--timeout-seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument(
        "--dry-run-fixture",
        type=str,
        default="",
        help="Optional path to a simulated connector status JSON (no network for Connect)",
    )
    args = parser.parse_args(argv)
    try:
        if args.dry_run_fixture:
            # Offline parse path for fixtures — still may TCP-check unless skipped.
            raise CollectionError(
                "Use collect_observation() with mocks in tests; "
                "CLI live collection is for future runtime only"
            )
        obs = collect_observation(
            connect_url=args.connect_url,
            connector_name=args.connector_name,
            kafka_bootstrap=args.kafka_bootstrap,
            source_id=args.source_id,
            timeout_seconds=args.timeout_seconds,
        )
        print(json.dumps(obs.as_dict(), indent=2))
        return 0
    except CollectionError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
