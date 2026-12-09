"""Validate Grafana dashboard JSON and historical pipeline metrics (offline dry-run)."""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from mlops.monitoring.publish_metrics import COUNT_KEYS, load_metrics

PACKAGE_DIR = Path(__file__).resolve().parent
DASHBOARDS_DIR = PACKAGE_DIR / "dashboards"
DATASOURCE_UID = "smartcommerce-bi"
EXPECTED_DASHBOARD_UIDS = {
    "sc-pipeline-quality": "pipeline_quality.json",
    "sc-streaming-ops": "streaming_operations.json",
}


class DashboardValidationError(ValueError):
    """Raised when dashboard or metrics dry-run validation fails."""


def rate(numerator: int | None, denominator: int | None) -> float | None:
    """Percent rate; NULL if any input unknown or denominator is zero."""
    if numerator is None or denominator is None:
        return None
    if denominator == 0:
        return None
    return 100.0 * numerator / denominator


def quarantine_rate(quarantine: int | None, silver: int | None) -> float | None:
    if quarantine is None:
        return None
    silver_v = 0 if silver is None else silver
    denom = silver_v + quarantine
    if denom == 0:
        return None
    return 100.0 * quarantine / denom


def load_dashboard(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise DashboardValidationError(f"missing dashboard: {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise DashboardValidationError(f"{path.name}: dashboard must be a JSON object")
    return payload


def validate_dashboard_structure(dash: dict[str, Any], *, filename: str) -> list[str]:
    errors: list[str] = []
    for key in ("uid", "title", "panels", "schemaVersion", "timezone"):
        if key not in dash:
            errors.append(f"{filename}: missing {key}")
    uid = dash.get("uid")
    if not isinstance(uid, str) or not (8 <= len(uid) <= 40):
        errors.append(f"{filename}: uid must be string length 8-40")
    panels = dash.get("panels") or []
    if not isinstance(panels, list) or not panels:
        errors.append(f"{filename}: panels must be a non-empty list")
        return errors
    ids: list[int] = []
    for panel in panels:
        if not isinstance(panel, dict):
            errors.append(f"{filename}: panel is not an object")
            continue
        pid = panel.get("id")
        if not isinstance(pid, int):
            errors.append(f"{filename}: panel id must be int")
        else:
            ids.append(pid)
        ds = panel.get("datasource")
        if panel.get("type") == "text" and not panel.get("targets"):
            continue
        if not isinstance(ds, dict) or ds.get("uid") != DATASOURCE_UID:
            errors.append(
                f"{filename}: panel {pid} datasource uid must be {DATASOURCE_UID}"
            )
        elif ds.get("type") != "postgres":
            errors.append(f"{filename}: panel {pid} datasource type must be postgres")
        for target in panel.get("targets") or []:
            if not isinstance(target, dict):
                continue
            raw = target.get("rawSql") or ""
            if "password" in raw.lower() or "secret" in raw.lower():
                errors.append(f"{filename}: panel {pid} SQL looks secret-bearing")
            tds = target.get("datasource")
            if isinstance(tds, dict) and tds.get("uid") not in {None, DATASOURCE_UID}:
                errors.append(f"{filename}: panel {pid} target datasource mismatch")
    if len(ids) != len(set(ids)):
        errors.append(f"{filename}: duplicate panel ids: {ids}")
    return errors


def assert_quality_sql_contract(dash: dict[str, Any]) -> None:
    joined = "\n".join(
        (t.get("rawSql") or "")
        for p in dash.get("panels") or []
        for t in (p.get("targets") or [])
    )
    for col in COUNT_KEYS:
        if col not in joined and col != "bronze_stream_rows":
            # bronze_stream_rows must appear (NULL-preserving)
            pass
    required_fragments = [
        "public.pipeline_metrics",
        "ORDER BY generated_at DESC LIMIT 1",
        "bronze_stream_rows",
        "rows_observed_on_both_paths",
        "$__timeFilter(generated_at)",
    ]
    for frag in required_fragments:
        if frag not in joined:
            raise DashboardValidationError(
                f"pipeline quality dashboard missing SQL fragment: {frag}"
            )
    if "COALESCE(bronze_stream_rows, 0)" in joined.replace(" ", ""):
        raise DashboardValidationError(
            "bronze_stream_rows must not be coalesced to zero in dashboard SQL"
        )


def assert_streaming_sql_contract(dash: dict[str, Any]) -> None:
    joined = "\n".join(
        (t.get("rawSql") or "")
        for p in dash.get("panels") or []
        for t in (p.get("targets") or [])
    )
    for frag in (
        "monitoring.streaming_health",
        "kafka_tcp_reachable",
        "kafka_protocol_healthy",
        "consumer_lag",
        "tasks_failed",
    ):
        if frag not in joined:
            raise DashboardValidationError(
                f"streaming dashboard missing SQL fragment: {frag}"
            )


def build_historical_report(metrics_path: Path) -> dict[str, Any]:
    metrics = load_metrics(metrics_path)
    generated_at: datetime = metrics["generated_at"]
    if generated_at.tzinfo is None:
        raise DashboardValidationError("generated_at must be UTC-aware")

    silver = metrics["silver_rows"]
    missing = metrics["silver_rows_with_customer_id_missing"]
    cancel = metrics["silver_cancellation_candidates"]
    quarantine = metrics["quarantine_rows"]

    unavailable_ops = {
        "kafka_tcp_reachable": None,
        "kafka_protocol_healthy": None,
        "connect_reachable": None,
        "connector_state": None,
        "tasks_running": None,
        "tasks_failed": None,
        "consumer_lag": None,
        "last_ingestion_at": None,
        "note": (
            "Operational streaming indicators are not present in pipeline_metrics.json. "
            "They require the collector + monitoring.streaming_health (RUNTIME PENDING)."
        ),
    }

    return {
        "status": "DRY-RUN VALIDATED",
        "mode": "dry-run",
        "network": False,
        "grafana": False,
        "postgres": False,
        "kafka": False,
        "spark": False,
        "metrics_source": str(metrics_path),
        "generated_at": generated_at.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        "grain": metrics["grain"],
        "historical_indicators": {
            "bronze_batch_rows": metrics["bronze_batch_rows"],
            "bronze_stream_rows": metrics["bronze_stream_rows"],
            "silver_rows": metrics["silver_rows"],
            "gold_fact_rows": metrics["gold_fact_rows"],
            "quarantine_rows": metrics["quarantine_rows"],
            "rows_observed_on_both_paths": metrics["rows_observed_on_both_paths"],
            "silver_rows_with_customer_id_missing": missing,
            "silver_cancellation_candidates": cancel,
        },
        "derived_rates": {
            "pct_unidentified_customers": rate(missing, silver),
            "pct_cancellation_candidates": rate(cancel, silver),
            "pct_quarantine_over_silver_plus_quarantine": quarantine_rate(
                quarantine, silver
            ),
            "note": "Rates stay null when numerator/denominator unknown or denom=0",
        },
        "timeseries_note": (
            "A single snapshot cannot produce a measured historical trend. "
            "Dashboard timeseries panels will show at most one point until more "
            "pipeline_metrics rows are published."
        ),
        "operational_indicators_unavailable": unavailable_ops,
        "dashboards": [],
    }


def run_dry_validation(metrics_path: Path) -> dict[str, Any]:
    report = build_historical_report(metrics_path)
    dashboards_meta = []
    all_errors: list[str] = []
    for uid, filename in EXPECTED_DASHBOARD_UIDS.items():
        path = DASHBOARDS_DIR / filename
        dash = load_dashboard(path)
        errors = validate_dashboard_structure(dash, filename=filename)
        if dash.get("uid") != uid:
            errors.append(f"{filename}: expected uid {uid}, got {dash.get('uid')}")
        all_errors.extend(errors)
        if filename == "pipeline_quality.json" and not errors:
            assert_quality_sql_contract(dash)
        if filename == "streaming_operations.json" and not errors:
            assert_streaming_sql_contract(dash)
        dashboards_meta.append(
            {
                "file": filename,
                "uid": dash.get("uid"),
                "title": dash.get("title"),
                "panel_count": len(dash.get("panels") or []),
                "panel_ids": [p.get("id") for p in dash.get("panels") or []],
                "refresh": dash.get("refresh"),
                "time": dash.get("time"),
                "datasource_uid": DATASOURCE_UID,
            }
        )
    if all_errors:
        raise DashboardValidationError("dashboard validation failed:\n- " + "\n- ".join(all_errors))
    report["dashboards"] = dashboards_meta
    report["datasource_uid"] = DATASOURCE_UID
    report["datasource_note"] = (
        "Reuse mlops/infrastructure/grafana/provisioning/datasources/bi-postgres.yml "
        "(uid=smartcommerce-bi). Do not provision a second competing datasource."
    )
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--metrics",
        type=Path,
        default=Path("reports/ops/pipeline_metrics.json"),
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if not args.dry_run:
        print("ERROR: only --dry-run is supported in offline sessions", file=sys.stderr)
        return 2
    try:
        report = run_dry_validation(args.metrics)
    except DashboardValidationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, allow_nan=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
