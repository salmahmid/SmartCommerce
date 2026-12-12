"""Unit tests for SmartCommerce Grafana monitoring (offline, mocked network)."""

from __future__ import annotations

import json
import socket
import urllib.error
from datetime import datetime, timezone
from io import BytesIO
from pathlib import Path
from typing import Any

import pytest

from mlops.monitoring import collector, collect_streaming_health, publish_streaming_health
from mlops.monitoring.collect_streaming_health import (
    CollectionError,
    collect_observation,
    parse_connector_status,
)
from mlops.monitoring.collector import CollectorConfigError, run_collector, validate_schedule
from mlops.monitoring.grafana import validate_dashboards
from mlops.monitoring.grafana.validate_dashboards import (
    DashboardValidationError,
    quarantine_rate,
    rate,
    run_dry_validation,
)
from mlops.monitoring.publish_metrics import load_metrics
from mlops.monitoring.publish_streaming_health import (
    StreamingHealthPublishError,
    format_dry_run,
    validate_observation,
)

ROOT = Path(__file__).resolve().parents[1]
METRICS = ROOT / "reports" / "ops" / "pipeline_metrics.json"
DASH_DIR = ROOT / "mlops" / "monitoring" / "grafana" / "dashboards"


def test_load_historical_metrics_preserves_null() -> None:
    metrics = load_metrics(METRICS)
    assert metrics["bronze_batch_rows"] == 1067371
    assert metrics["bronze_stream_rows"] is None
    assert metrics["silver_rows"] == 1067371
    assert metrics["gold_fact_rows"] == 1067371
    assert metrics["quarantine_rows"] == 0
    assert metrics["rows_observed_on_both_paths"] == 0
    assert metrics["silver_rows_with_customer_id_missing"] == 243007
    assert metrics["silver_cancellation_candidates"] == 19494
    assert metrics["generated_at"].tzinfo is not None
    assert metrics["generated_at"].utcoffset() is not None


def test_rates_with_valid_and_zero_denominator() -> None:
    assert rate(243007, 1067371) == pytest.approx(100.0 * 243007 / 1067371)
    assert rate(10, 0) is None
    assert rate(None, 10) is None
    assert rate(10, None) is None
    assert quarantine_rate(0, 1067371) == 0.0
    assert quarantine_rate(5, 5) == pytest.approx(50.0)
    assert quarantine_rate(None, 10) is None
    assert quarantine_rate(0, 0) is None


def test_grafana12_postgres_database_is_under_json_data() -> None:
    """Grafana 12 ignores top-level database; panels then show No data."""
    text = (
        ROOT
        / "mlops"
        / "infrastructure"
        / "grafana"
        / "provisioning"
        / "datasources"
        / "bi-postgres.yml"
    ).read_text(encoding="utf-8")
    assert "jsonData:" in text
    assert "database: $POSTGRES_BI_DB" in text
    # jsonData.database must be present; a lone top-level database is insufficient.
    json_block = text.split("jsonData:", 1)[1]
    assert "database:" in json_block


def test_dashboard_json_unique_panels_and_datasource() -> None:
    for name in ("pipeline_quality.json", "streaming_operations.json"):
        dash = json.loads((DASH_DIR / name).read_text(encoding="utf-8"))
        ids = [p["id"] for p in dash["panels"]]
        assert len(ids) == len(set(ids))
        for panel in dash["panels"]:
            if panel.get("type") == "text":
                continue
            assert panel["datasource"]["uid"] == "smartcommerce-bi"
            assert panel["datasource"]["type"] == "postgres"


def test_no_secrets_in_provisioning_and_dashboards() -> None:
    root = ROOT / "mlops" / "monitoring" / "grafana"
    forbidden = ("PASSWORD=secret", "CHANGE_ME_", "BEGIN RSA", "postgres://user:pass@")
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        if path.suffix not in {".json", ".yml", ".yaml", ".md", ".sql", ".py"}:
            continue
        text = path.read_text(encoding="utf-8")
        for token in forbidden:
            assert token not in text, f"{token} in {path}"
        # allow env-var password references only in infrastructure, not here
        assert "secureJsonData:" not in text


def test_quality_sql_selects_latest_snapshot_not_sum() -> None:
    dash = json.loads((DASH_DIR / "pipeline_quality.json").read_text(encoding="utf-8"))
    sqls = "\n".join(
        t.get("rawSql", "") for p in dash["panels"] for t in p.get("targets") or []
    )
    assert "ORDER BY generated_at DESC LIMIT 1" in sqls
    assert "SUM(bronze_batch_rows)" not in sqls.upper().replace(" ", "")
    assert "COALESCE(bronze_stream_rows" not in sqls.replace(" ", "")


def test_parse_connector_running_and_failed() -> None:
    state, total, running, failed, err = parse_connector_status(
        {
            "name": "smartcommerce-transactions-raw",
            "connector": {"state": "RUNNING"},
            "tasks": [{"id": 0, "state": "RUNNING"}],
        }
    )
    assert err is None
    assert state == "RUNNING"
    assert (total, running, failed) == (1, 1, 0)

    state, total, running, failed, err = parse_connector_status(
        {
            "connector": {"state": "FAILED"},
            "tasks": [{"id": 0, "state": "FAILED"}, {"id": 1, "state": "RUNNING"}],
        }
    )
    assert state == "FAILED"
    assert (total, running, failed) == (2, 1, 1)


def test_collect_observation_mocked_running(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_tcp(host, port, timeout):
        return True

    responses = {
        "http://connect:8083/": (200, {}, None),
        "http://connect:8083/connectors/smartcommerce-transactions-raw/status": (
            200,
            {
                "connector": {"state": "RUNNING"},
                "tasks": [{"id": 0, "state": "RUNNING"}],
            },
            None,
        ),
    }

    def fake_http(url, timeout):
        return responses[url]

    monkeypatch.setattr(collect_streaming_health, "check_tcp_reachable", fake_tcp)
    monkeypatch.setattr(collect_streaming_health, "_http_get_json", fake_http)
    obs = collect_observation(
        connect_url="http://connect:8083",
        kafka_bootstrap="kafka:9092",
        timeout_seconds=1,
        observed_at=datetime(2026, 12, 9, 12, 0, tzinfo=timezone.utc),
    )
    assert obs.kafka_tcp_reachable is True
    assert obs.kafka_protocol_healthy is None
    assert obs.connect_reachable is True
    assert obs.connector_state == "RUNNING"
    assert obs.tasks_running == 1
    assert obs.tasks_failed == 0
    assert obs.consumer_lag is None
    assert obs.collection_status == "ok"


def test_collect_observation_failed_task(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(collect_streaming_health, "check_tcp_reachable", lambda *a, **k: True)

    def fake_http(url, timeout):
        if url.endswith("/"):
            return 200, {}, None
        return (
            200,
            {
                "connector": {"state": "RUNNING"},
                "tasks": [{"id": 0, "state": "FAILED"}],
            },
            None,
        )

    monkeypatch.setattr(collect_streaming_health, "_http_get_json", fake_http)
    obs = collect_observation(connect_url="http://connect:8083", timeout_seconds=1)
    assert obs.tasks_failed == 1
    assert obs.collection_status == "partial"


def test_collect_connector_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(collect_streaming_health, "check_tcp_reachable", lambda *a, **k: False)

    def fake_http(url, timeout):
        if url.endswith("/"):
            return 200, {}, None
        return 404, None, "http_404"

    monkeypatch.setattr(collect_streaming_health, "_http_get_json", fake_http)
    obs = collect_observation(connect_url="http://connect:8083", timeout_seconds=1)
    assert obs.collection_status == "connector_missing"
    assert obs.connector_state is None


def test_collect_timeout_and_invalid_json(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(collect_streaming_health, "check_tcp_reachable", lambda *a, **k: True)

    def timeout_http(url, timeout):
        return None, None, "timeout"

    monkeypatch.setattr(collect_streaming_health, "_http_get_json", timeout_http)
    obs = collect_observation(connect_url="http://connect:8083", timeout_seconds=1)
    assert obs.collection_status == "timeout"

    def bad_json(url, timeout):
        if url.endswith("/"):
            return 200, {}, None
        return 200, None, "invalid_json"

    monkeypatch.setattr(collect_streaming_health, "_http_get_json", bad_json)
    obs2 = collect_observation(connect_url="http://connect:8083", timeout_seconds=1)
    assert obs2.collection_status == "invalid_response"


def test_tcp_versus_protocol_distinction(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(collect_streaming_health, "check_tcp_reachable", lambda *a, **k: True)
    monkeypatch.setattr(
        collect_streaming_health,
        "_http_get_json",
        lambda *a, **k: (None, None, "network_error"),
    )
    obs = collect_observation(connect_url="http://connect:8083", timeout_seconds=1)
    assert obs.kafka_tcp_reachable is True
    assert obs.kafka_protocol_healthy is None
    assert obs.connect_reachable is False


def test_unknown_lag_preserved_in_validation() -> None:
    row = validate_observation(
        {
            "observation_id": "sh-test",
            "observed_at": "2026-12-09T12:00:00Z",
            "source_id": "test",
            "collection_status": "ok",
            "connector_state": None,
            "consumer_lag": None,
            "kafka_protocol_healthy": None,
            "tasks_total": 1,
            "tasks_running": 1,
            "tasks_failed": 0,
        }
    )
    assert row["consumer_lag"] is None
    assert row["connector_state"] is None


def test_publish_dry_run_format() -> None:
    row = validate_observation(
        {
            "observation_id": "sh-test",
            "observed_at": "2026-12-09T12:00:00Z",
            "source_id": "test",
            "collection_status": "partial",
            "connector_state": "FAILED",
            "tasks_total": 1,
            "tasks_running": 0,
            "tasks_failed": 1,
            "kafka_tcp_reachable": True,
            "kafka_protocol_healthy": None,
            "connect_reachable": True,
            "consumer_lag": None,
        }
    )
    text = format_dry_run(row)
    assert "no PostgreSQL connection opened" in text
    assert "FAILED" in text


def test_reject_coercing_unknown_state_and_bad_tasks() -> None:
    with pytest.raises(StreamingHealthPublishError):
        validate_observation(
            {
                "observation_id": "x",
                "observed_at": "2026-12-09T12:00:00Z",
                "source_id": "s",
                "collection_status": "ok",
                "tasks_total": 1,
                "tasks_running": 1,
                "tasks_failed": 1,
            }
        )


def test_collector_interval_validation_and_controlled_stop() -> None:
    with pytest.raises(CollectorConfigError):
        validate_schedule(15, 15)
    with pytest.raises(CollectorConfigError):
        validate_schedule(0, 1)

    calls = {"n": 0}

    def fake_collect(**kwargs):
        calls["n"] += 1
        return collect_streaming_health.StreamingHealthObservation(
            observation_id=f"id-{calls['n']}",
            observed_at=datetime(2026, 12, 9, 12, 0, calls["n"], tzinfo=timezone.utc),
            source_id="t",
            kafka_bootstrap="x:9092",
            connect_url="http://c",
            kafka_tcp_reachable=True,
            kafka_protocol_healthy=None,
            connect_reachable=True,
            connector_name="smartcommerce-transactions-raw",
            connector_state="RUNNING",
            tasks_total=1,
            tasks_running=1,
            tasks_failed=0,
            consumer_lag=None,
            last_ingestion_at=None,
            collection_status="ok",
            error_code=None,
        )

    sleeps: list[float] = []
    stop_after = {"flag": False}

    def sleep_fn(seconds: float) -> None:
        sleeps.append(seconds)
        stop_after["flag"] = True

    results = run_collector(
        interval_seconds=15,
        max_iterations=10,
        timeout_seconds=5,
        collect_fn=fake_collect,
        sleep_fn=sleep_fn,
        should_stop=lambda: stop_after["flag"],
    )
    assert len(results) == 1
    assert sleeps == [15]
    assert calls["n"] == 1


def test_dry_run_dashboards_no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def fail(*_a, **_k):
        raise AssertionError("network")

    monkeypatch.setattr(socket, "create_connection", fail)
    monkeypatch.setattr(
        "urllib.request.urlopen",
        fail,
    )
    report = run_dry_validation(METRICS)
    assert report["status"] == "DRY-RUN VALIDATED"
    assert report["historical_indicators"]["bronze_stream_rows"] is None
    assert report["derived_rates"]["pct_unidentified_customers"] == pytest.approx(
        100.0 * 243007 / 1067371
    )
    assert len(report["dashboards"]) == 2
    assert report["network"] is False


def test_cli_validate_requires_dry_run() -> None:
    rc = validate_dashboards.main(["--metrics", str(METRICS)])
    assert rc == 2


def test_collector_plan_only_cli() -> None:
    rc = collector.main(
        ["--plan-only", "--interval-seconds", "15", "--timeout-seconds", "5"]
    )
    assert rc == 0
