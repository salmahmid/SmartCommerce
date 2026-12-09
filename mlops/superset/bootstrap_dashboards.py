"""Idempotent Superset bootstrap planner / adapter for SmartCommerce dashboards.

Primary method: Apache Superset REST API v1 (candidate image apache/superset:4.0.2).

Sources consulted (documentation / discussions, not a live server):
- https://superset.apache.org/developer_docs/api/ (login, csrf, dataset/chart/dashboard)
- GitHub discussions on CSRF + Bearer for chart create (incl. reports citing 4.0.2)

This module distinguishes:
1. Internal SmartCommerce manifest (dashboard_spec / JSON under dashboards/)
2. REST adapter payloads (PROPOSED) — SUPERSET IMPORT VALIDATION PENDING

Dry-run never opens a network connection.
Deploy mode is opt-in and still refuses to delete foreign dashboards.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urljoin

from mlops.superset.dashboard_spec import (
    CHART_SPECS,
    DASHBOARD_SPECS,
    DATASET_SPECS,
    DASHBOARDS_DIR,
    manifest_dict,
    render_dataset_sql,
    validate_spec_integrity,
)

DEFAULT_DATABASE_NAME = "SmartCommerce BI"
DEFAULT_SCHEMA = "bi"


class BootstrapError(RuntimeError):
    """Raised when bootstrap planning or deploy fails."""


@dataclass(frozen=True)
class SupersetConnection:
    base_url: str
    username: str
    password: str
    database_name: str = DEFAULT_DATABASE_NAME


def _env_password(*names: str) -> str | None:
    for name in names:
        value = os.environ.get(name)
        if value is not None and value != "":
            return value
    return None


def load_connection_from_env() -> SupersetConnection:
    base = os.environ.get("SMARTCOMMERCE_SUPERSET_URL", "").rstrip("/")
    user = os.environ.get("SMARTCOMMERCE_SUPERSET_USERNAME", "")
    password = _env_password(
        "SMARTCOMMERCE_SUPERSET_PASSWORD",
        "SUPERSET_ADMIN_PASSWORD",
    )
    database_name = os.environ.get(
        "SMARTCOMMERCE_SUPERSET_DATABASE_NAME", DEFAULT_DATABASE_NAME
    )
    missing = []
    if not base:
        missing.append("SMARTCOMMERCE_SUPERSET_URL")
    if not user:
        missing.append("SMARTCOMMERCE_SUPERSET_USERNAME")
    if not password:
        missing.append("SMARTCOMMERCE_SUPERSET_PASSWORD")
    if missing:
        raise BootstrapError("Missing deploy env: " + ", ".join(missing))
    return SupersetConnection(base, user, password, database_name)


def write_manifest_files() -> list[Path]:
    """Materialize internal JSON manifests (not official Superset export)."""
    DASHBOARDS_DIR.mkdir(parents=True, exist_ok=True)
    charts_dir = Path(__file__).resolve().parent / "charts"
    charts_dir.mkdir(parents=True, exist_ok=True)

    written: list[Path] = []
    for dash in DASHBOARD_SPECS:
        charts = [c for c in CHART_SPECS if c.dashboard_id == dash.dashboard_id]
        payload = {
            "format": "smartcommerce_superset_manifest_v1",
            "not_official_superset_export": True,
            "dashboard_id": dash.dashboard_id,
            "title": dash.title,
            "description": dash.description,
            "charts": [
                {
                    "chart_id": c.chart_id,
                    "title": c.title,
                    "dataset_id": c.dataset_id,
                    "viz_type": c.viz_type,
                    "metrics": list(c.metrics),
                    "dimensions": list(c.dimensions),
                    "filters_scope": list(c.filters_scope),
                    "notes": c.notes,
                    "params_status": c.params_status,
                }
                for c in charts
            ],
            "datasets": [
                {
                    "dataset_id": d.dataset_id,
                    "sql_file": d.sql_file,
                    "grouping_level": d.grouping_level,
                    "allowed_filters": list(d.allowed_filters),
                    "forbidden_filters": list(d.forbidden_filters),
                }
                for d in DATASET_SPECS
                if d.dataset_id in {c.dataset_id for c in charts}
            ],
        }
        path = DASHBOARDS_DIR / f"{dash.dashboard_id}.json"
        path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        written.append(path)

    index = Path(__file__).resolve().parent / "charts" / "index.json"
    index.write_text(
        json.dumps(
            {
                "format": "smartcommerce_superset_manifest_v1",
                "not_official_superset_export": True,
                "charts": [
                    {
                        "chart_id": c.chart_id,
                        "dashboard_id": c.dashboard_id,
                        "dataset_id": c.dataset_id,
                        "viz_type": c.viz_type,
                    }
                    for c in CHART_SPECS
                ],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )
    written.append(index)
    return written


def build_deploy_plan(run_id: str) -> dict[str, Any]:
    errors = validate_spec_integrity()
    if errors:
        raise BootstrapError("Spec integrity failures:\n- " + "\n- ".join(errors))
    if not run_id or not str(run_id).strip():
        raise BootstrapError("run_id is required")

    datasets = []
    for spec in DATASET_SPECS:
        datasets.append(
            {
                "stable_key": spec.dataset_id,
                "table_name": spec.dataset_id,
                "schema": DEFAULT_SCHEMA if spec.grouping_level is not None else "",
                "sql": render_dataset_sql(spec.dataset_id, run_id),
                "api": {
                    "method": "POST",
                    "path": "/api/v1/dataset/",
                    "lookup": "/api/v1/dataset/?q=(filters:!((col:table_name,opr:eq,value:"
                    + spec.dataset_id
                    + ")))",
                    "status": "PROPOSED — SUPERSET IMPORT VALIDATION PENDING",
                },
            }
        )

    charts = []
    for chart in CHART_SPECS:
        # Minimal params skeleton — exact viz param schemas require runtime validation.
        params = {
            "datasource": f"TBD_DATASET_ID__{chart.dataset_id}",
            "viz_type": chart.viz_type,
            "metrics": list(chart.metrics),
            "groupby": list(chart.dimensions),
            "row_limit": 10000,
            "adhoc_filters": [
                {
                    "clause": "WHERE",
                    "expressionType": "SIMPLE",
                    "subject": "run_id",
                    "operator": "==",
                    "comparator": run_id,
                }
            ],
            "smartcommerce_chart_id": chart.chart_id,
        }
        if chart.chart_id == "sp_top_countries":
            params["row_limit"] = 10
            params["order_desc"] = True
        charts.append(
            {
                "stable_key": chart.chart_id,
                "slice_name": f"SC::{chart.chart_id}::{chart.title}",
                "viz_type": chart.viz_type,
                "dataset_id": chart.dataset_id,
                "params": params,
                "api": {
                    "method": "POST",
                    "path": "/api/v1/chart/",
                    "status": "PROPOSED — SUPERSET IMPORT VALIDATION PENDING",
                },
                "idempotency": (
                    "Find existing slice by slice_name prefix SC::{chart_id}:: ; "
                    "do not delete; skip create on exact match; conflict if foreign title."
                ),
            }
        )

    dashboards = []
    for dash in DASHBOARD_SPECS:
        dashboards.append(
            {
                "stable_key": dash.dashboard_id,
                "dashboard_title": dash.title,
                "chart_ids": list(dash.chart_ids),
                "api": {
                    "method": "POST",
                    "path": "/api/v1/dashboard/",
                    "status": "PROPOSED — SUPERSET IMPORT VALIDATION PENDING",
                },
                "idempotency": (
                    "Find by dashboard_title; never delete; never modify dashboards "
                    "without SmartCommerce — prefix/title."
                ),
            }
        )

    return {
        "status": "plan_only",
        "run_id": run_id,
        "auth_flow_documented": [
            "POST /api/v1/security/login",
            "GET /api/v1/security/csrf_token/",
            "Authorization: Bearer <access_token>",
            "X-CSRFToken: <csrf>",
        ],
        "database_connection_name": DEFAULT_DATABASE_NAME,
        "datasets": datasets,
        "charts": charts,
        "dashboards": dashboards,
        "counts": {
            "datasets": len(datasets),
            "charts": len(charts),
            "dashboards": len(dashboards),
        },
        "safety": {
            "delete_existing": False,
            "modify_foreign_dashboards": False,
            "store_passwords_in_json": False,
        },
    }


class _SupersetRestClient:
    """Minimal urllib client. Not exercised in dry-run sessions."""

    def __init__(self, conn: SupersetConnection) -> None:
        self.conn = conn
        self._token: str | None = None
        self._csrf: str | None = None
        self._cookie: str | None = None

    def _url(self, path: str) -> str:
        return urljoin(self.conn.base_url + "/", path.lstrip("/"))

    def login(self) -> None:
        payload = json.dumps(
            {
                "username": self.conn.username,
                "password": self.conn.password,
                "provider": "db",
                "refresh": True,
            }
        ).encode("utf-8")
        req = urllib.request.Request(
            self._url("/api/v1/security/login"),
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        token = body.get("access_token")
        if not token:
            raise BootstrapError("Superset login response missing access_token")
        self._token = token

        csrf_req = urllib.request.Request(
            self._url("/api/v1/security/csrf_token/"),
            headers={"Authorization": f"Bearer {self._token}"},
            method="GET",
        )
        with urllib.request.urlopen(csrf_req, timeout=30) as resp:
            cookie = resp.headers.get("Set-Cookie")
            csrf_body = json.loads(resp.read().decode("utf-8"))
        self._csrf = csrf_body.get("result")
        self._cookie = cookie
        if not self._csrf:
            raise BootstrapError("Superset CSRF token missing")

    def request_json(self, method: str, path: str, payload: dict[str, Any] | None = None) -> dict:
        if not self._token or not self._csrf:
            raise BootstrapError("Not authenticated")
        headers = {
            "Authorization": f"Bearer {self._token}",
            "X-CSRFToken": self._csrf,
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Referer": self.conn.base_url,
        }
        if self._cookie:
            headers["Cookie"] = self._cookie
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(
            self._url(path), data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            # Do not include response body if it might echo secrets; length only.
            raise BootstrapError(
                f"Superset HTTP {exc.code} on {method} {path} (body_bytes={exc.fp.read().__len__() if exc.fp else 0})"
            ) from exc


def deploy_plan(plan: dict[str, Any], conn: SupersetConnection) -> dict[str, Any]:
    """Attempt REST create/lookup. RUNTIME / IMPORT VALIDATION PENDING until proven."""
    client = _SupersetRestClient(conn)
    client.login()
    # Database lookup is required before dataset create; exact filter query syntax
    # varies — mark pending after documenting the intended flow.
    return {
        "status": "SUPERSET IMPORT VALIDATION PENDING",
        "note": (
            "Login+CSRF client implemented against documented API routes, but dataset "
            "create/update/idempotent chart wiring was not executed against a live "
            "Superset 4.0.2 in this session."
        ),
        "database_name": conn.database_name,
        "planned_counts": plan["counts"],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Write manifests and print deploy plan without network",
    )
    parser.add_argument(
        "--deploy",
        action="store_true",
        help="Contact Superset REST API (forbidden in offline sessions)",
    )
    parser.add_argument(
        "--write-manifests",
        action="store_true",
        default=True,
        help="Materialize internal JSON manifests under dashboards/ and charts/",
    )
    args = parser.parse_args(argv)

    if args.deploy and args.dry_run:
        print("ERROR: choose either --dry-run or --deploy", file=sys.stderr)
        return 2
    if not args.deploy and not args.dry_run:
        # Default to dry-run for safety.
        args.dry_run = True

    try:
        if args.write_manifests:
            written = write_manifest_files()
        else:
            written = []
        plan = build_deploy_plan(args.run_id)
        if args.dry_run:
            result = {
                "status": "DRY-RUN VALIDATED",
                "manifests_written": [str(p) for p in written],
                "plan": plan,
                "full_manifest_keys": list(manifest_dict().keys()),
                "network": False,
            }
            print(json.dumps(result, indent=2))
            return 0

        conn = load_connection_from_env()
        deploy_result = deploy_plan(plan, conn)
        # Never print password / token.
        print(json.dumps({"manifests_written": [str(p) for p in written], **deploy_result}, indent=2))
        return 0
    except BootstrapError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
