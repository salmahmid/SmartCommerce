"""Idempotent Superset bootstrap planner / adapter for SmartCommerce dashboards.

Primary method: Apache Superset REST API v1 (collective pin apache/superset:4.1.2).

Sources consulted:
- https://superset.apache.org/developer_docs/api/ (login, csrf, dataset/chart/dashboard)
- Live validation against SmartCommerce Compose Superset 4.1.2 (étape 3.19)

This module distinguishes:
1. Internal SmartCommerce manifest (dashboard_spec / JSON under dashboards/)
2. REST adapter payloads used by --deploy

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
from urllib.parse import quote, urljoin

from mlops.superset.dashboard_spec import (
    CHART_SPECS,
    DASHBOARD_SPECS,
    DATASET_SPECS,
    DASHBOARDS_DIR,
    chart_by_id,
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
    """Minimal urllib client for Superset REST v1 (Bearer + CSRF)."""

    def __init__(self, conn: SupersetConnection) -> None:
        self.conn = conn
        self._token: str | None = None
        self._csrf: str | None = None
        self._cookie: str | None = None
        self.user_id: int | None = None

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

        # Superset 4.1.2 JWT login often cannot call /api/v1/me/ (401). Owners optional.
        self.user_id = None
        for path in ("/api/v1/me/", "/api/v1/me"):
            try:
                me = self.request_json("GET", path)
                result = me.get("result") or me
                if isinstance(result, dict) and result.get("id"):
                    self.user_id = result["id"]
                    break
            except BootstrapError:
                continue

    def request_json(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
        *,
        rison: str | None = None,
    ) -> dict:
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
        url = self._url(path)
        if rison:
            url = f"{url}?q={quote(rison, safe='')}"
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=90) as resp:
                raw = resp.read().decode("utf-8")
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            body = exc.fp.read() if exc.fp else b""
            # Never echo bodies that might include SQLAlchemy URIs/passwords.
            raise BootstrapError(
                f"Superset HTTP {exc.code} on {method} {path} (body_bytes={len(body)})"
            ) from exc


def _rison_eq(col: str, value: str) -> str:
    # Minimal rison filter for exact string match.
    safe = value.replace("'", "")
    return f"(filters:!((col:{col},opr:eq,value:'{safe}')))"


def _metric_param(metric_name: str, *, aggregate: str = "SUM") -> Any:
    # Prefer simple column metrics when available; fall back to SUM adhoc.
    # Text identity columns (e.g. model_name) must use MIN/MAX — SUM(text) fails on PG.
    return {
        "expressionType": "SIMPLE",
        "column": {"column_name": metric_name},
        "aggregate": aggregate,
        "label": metric_name,
    }


# Compact 12-column rows: (logical_chart_id, width, height).
# KPI cards stay readable; charts keep a ROW parent (width TypeError fix).
DASHBOARD_LAYOUT_ROWS: dict[str, list[list[tuple[str, int, int]]]] = {
    "sales_performance": [
        [
            ("sp_kpi_gross_sales", 4, 22),
            ("sp_kpi_sales_invoices", 4, 22),
            ("sp_kpi_customers", 4, 22),
        ],
        [
            ("sp_kpi_avg_basket", 3, 22),
            ("sp_kpi_lines", 3, 22),
            ("sp_kpi_signed_amount", 3, 22),
            ("sp_kpi_signed_qty", 3, 22),
        ],
        [
            ("sp_monthly_gross", 6, 42),
            ("sp_monthly_lines", 6, 42),
        ],
        [
            ("sp_top_countries", 6, 42),
            ("sp_category_mix", 6, 42),
        ],
        [("sp_country_table", 12, 50)],
        [("sp_month_country", 12, 50)],
    ],
    "sales_forecasting": [
        [
            ("sf_selected_model", 6, 28),
            ("sf_next_day", 6, 28),
        ],
        [("sf_actual_vs_pred", 12, 46)],
        [
            ("sf_model_comparison", 6, 42),
            ("sf_absolute_errors", 6, 42),
        ],
    ],
}


def _layout_rows_for(
    dashboard_id: str | None,
    chart_entries: list[tuple[str, int, str]],
) -> list[list[tuple[str, int, int, int, str]]]:
    """Return rows of (logical_id, numeric_id, width, height, slice_name)."""
    by_logical = {
        logical_id: (numeric_id, slice_name)
        for logical_id, numeric_id, slice_name in chart_entries
    }
    planned = DASHBOARD_LAYOUT_ROWS.get(dashboard_id or "")
    if planned:
        rows: list[list[tuple[str, int, int, int, str]]] = []
        seen: set[str] = set()
        for row in planned:
            built: list[tuple[str, int, int, int, str]] = []
            for logical_id, width, height in row:
                if logical_id not in by_logical:
                    continue
                numeric_id, slice_name = by_logical[logical_id]
                built.append((logical_id, numeric_id, width, height, slice_name))
                seen.add(logical_id)
            if built:
                rows.append(built)
        for logical_id, numeric_id, slice_name in chart_entries:
            if logical_id not in seen:
                rows.append([(logical_id, numeric_id, 12, 50, slice_name)])
        return rows
    return [
        [(logical_id, numeric_id, 12, 50, slice_name)]
        for logical_id, numeric_id, slice_name in chart_entries
    ]


def build_dashboard_position(
    *,
    dashboard_title: str,
    chart_entries: list[tuple[str, int, str]],
    dashboard_id: str | None = None,
) -> dict[str, Any]:
    """Build Superset 4.1.2-compatible position_json.

    Official example (tag 4.1.2 ``misc_dashboard.py``) places CHART nodes under
    ROW nodes that are GRID children — never as direct GRID children. The
    frontend CHART layout resolves parent row geometry when computing widths;
    a CHART parented only to GRID yields:
    ``TypeError: Cannot read properties of undefined (reading 'width')``.
    """
    if not chart_entries:
        raise BootstrapError("dashboard layout requires at least one chart")

    row_ids: list[str] = []
    position: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": row_ids,
            "parents": ["ROOT_ID"],
        },
        "HEADER_ID": {
            "id": "HEADER_ID",
            "type": "HEADER",
            "meta": {"text": dashboard_title},
        },
    }

    for row_index, row in enumerate(_layout_rows_for(dashboard_id, chart_entries)):
        row_id = f"ROW-{row[0][0]}" if len(row) == 1 else f"ROW-{row_index}-{row[0][0]}"
        row_ids.append(row_id)
        child_ids: list[str] = []
        for logical_id, numeric_id, width, height, slice_name in row:
            chart_component_id = f"CHART-{numeric_id}"
            child_ids.append(chart_component_id)
            position[chart_component_id] = {
                "type": "CHART",
                "id": chart_component_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID", row_id],
                "meta": {
                    "chartId": int(numeric_id),
                    "height": int(height),
                    "width": int(width),
                    "sliceName": slice_name,
                },
            }
        position[row_id] = {
            "type": "ROW",
            "id": row_id,
            "children": child_ids,
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    return position


def chart_ids_from_position(position: dict[str, Any]) -> list[int]:
    """Return unique chartId values referenced by CHART nodes in position_json."""
    ids: list[int] = []
    for node in position.values():
        if not isinstance(node, dict) or node.get("type") != "CHART":
            continue
        meta = node.get("meta") if isinstance(node.get("meta"), dict) else {}
        chart_id = meta.get("chartId")
        if isinstance(chart_id, int):
            ids.append(chart_id)
    return sorted(set(ids))


def association_errors(
    *,
    layout_chart_ids: list[int],
    associated_chart_ids: list[int],
    existing_chart_ids: list[int] | None = None,
) -> list[str]:
    """Detect missing dashboard↔slice links (GitHub apache/superset#32966).

    A non-empty position_json is NOT proof of association: Superset 4.1.2 stores
    links in dashboard_slices / Dashboard.slices, populated when json_metadata
    contains ``positions`` and UpdateDashboardCommand calls set_dash_metadata.
    """
    errors: list[str] = []
    layout = set(layout_chart_ids)
    associated = set(associated_chart_ids)
    if layout - associated:
        errors.append(
            "dashboard.slices missing chart ids referenced by layout: "
            + ",".join(str(i) for i in sorted(layout - associated))
        )
    if associated - layout:
        errors.append(
            "dashboard.slices has unexpected chart ids not in layout: "
            + ",".join(str(i) for i in sorted(associated - layout))
        )
    if existing_chart_ids is not None:
        missing_objects = layout - set(existing_chart_ids)
        if missing_objects:
            errors.append(
                "layout references non-existent charts: "
                + ",".join(str(i) for i in sorted(missing_objects))
            )
    return errors


def validate_dashboard_position(position: dict[str, Any]) -> list[str]:
    """Return layout defects that reproduce the Superset CHART width TypeError."""
    errors: list[str] = []
    if position.get("DASHBOARD_VERSION_KEY") != "v2":
        errors.append("DASHBOARD_VERSION_KEY must be 'v2'")
    root = position.get("ROOT_ID")
    grid = position.get("GRID_ID")
    if not isinstance(root, dict) or root.get("type") != "ROOT":
        errors.append("ROOT_ID missing or invalid")
    if not isinstance(grid, dict) or grid.get("type") != "GRID":
        errors.append("GRID_ID missing or invalid")
        return errors

    grid_children = grid.get("children") or []
    if not isinstance(grid_children, list) or not grid_children:
        errors.append("GRID_ID.children must be a non-empty list of ROW ids")

    for child_id in grid_children:
        child = position.get(child_id)
        if not isinstance(child, dict):
            errors.append(f"GRID child {child_id!r} missing from position map")
            continue
        if child.get("type") == "CHART":
            errors.append(
                f"CHART {child_id!r} is a direct GRID child; wrap it in a ROW "
                "(Superset 4.1.2 frontend reads parent row width)"
            )
        elif child.get("type") != "ROW":
            errors.append(f"GRID child {child_id!r} must be ROW, got {child.get('type')!r}")
        else:
            row_width = 0
            for chart_key in child.get("children") or []:
                chart_node = position.get(chart_key) or {}
                chart_meta = chart_node.get("meta") if isinstance(chart_node, dict) else {}
                width = chart_meta.get("width") if isinstance(chart_meta, dict) else None
                if isinstance(width, int):
                    row_width += width
            if row_width > 12:
                errors.append(f"{child_id}: row width {row_width} exceeds 12")

    for key, node in position.items():
        if not isinstance(node, dict) or node.get("type") != "CHART":
            continue
        meta = node.get("meta")
        parents = node.get("parents") or []
        if not isinstance(meta, dict):
            errors.append(f"{key}: meta must be an object")
            continue
        for field in ("width", "height", "chartId"):
            if field not in meta:
                errors.append(f"{key}: meta.{field} missing")
            elif field in {"width", "height", "chartId"} and not isinstance(
                meta[field], int
            ):
                errors.append(f"{key}: meta.{field} must be int")
        if meta.get("width") is not None and (
            not isinstance(meta.get("width"), int) or meta["width"] <= 0
        ):
            errors.append(f"{key}: meta.width must be a positive int")
        elif isinstance(meta.get("width"), int) and meta["width"] > 12:
            errors.append(f"{key}: meta.width must be <= 12")
        if not any(isinstance(p, str) and p.startswith("ROW-") for p in parents):
            errors.append(f"{key}: parents must include a ROW-* ancestor")
        for parent_id in parents:
            if parent_id not in position:
                errors.append(f"{key}: parent {parent_id!r} missing from position map")
        if node.get("id") != key:
            errors.append(f"{key}: component id {node.get('id')!r} mismatches map key")
    return errors


def _chart_params(chart: Any, dataset_numeric_id: int, run_id: str) -> dict[str, Any]:
    params: dict[str, Any] = {
        "datasource": f"{dataset_numeric_id}__table",
        "viz_type": chart.viz_type,
        "row_limit": 10000,
        # Historical retail/ML windows are 2009–2011; a UI default of "Last week"
        # (relative to 2026) would blank every chart with "No data".
        "time_range": "No filter",
        "adhoc_filters": [],
        "extra_filters": [],
        "smartcommerce_chart_id": chart.chart_id,
    }
    if chart.viz_type == "big_number_total":
        metric = chart.metrics[0] if chart.metrics else None
        params["metric"] = _metric_param(metric) if metric else None
        params["subheader"] = chart.title
        if metric in {
            "gross_sales_amount",
            "average_sales_invoice_amount",
            "signed_line_amount",
        }:
            params["y_axis_format"] = ",.2f"
        elif metric:
            params["y_axis_format"] = ",.0f"
    elif chart.viz_type in {
        "echarts_timeseries_line",
        "echarts_timeseries_bar",
        "line",
    }:
        params["metrics"] = [_metric_param(m) for m in chart.metrics]
        # Timeseries buildQuery concatenates x_axis + groupby. Repeating the
        # x-axis column in groupby yields Duplicate column/metric labels.
        x_axis = chart.dimensions[0] if chart.dimensions else None
        params["x_axis"] = x_axis
        params["groupby"] = [d for d in chart.dimensions if d != x_axis]
    elif chart.viz_type in {"table", "pivot_table_v2"}:
        if chart.chart_id == "sf_selected_model":
            # Text identity: raw table, not a numeric Big Number.
            params["query_mode"] = "raw"
            params["all_columns"] = ["model_name"]
            params["groupby"] = []
            params["metrics"] = []
        else:
            # Unset query_mode + all_columns ⇒ raw mode, and extractQueryFields
            # concatenates groupby + all_columns + metrics → duplicate labels.
            params["query_mode"] = "aggregate"
            params["metrics"] = [_metric_param(m) for m in chart.metrics]
            params["groupby"] = list(chart.dimensions)
    elif chart.viz_type == "pie":
        metric = chart.metrics[0] if chart.metrics else None
        params["metric"] = _metric_param(metric) if metric else None
        params["groupby"] = list(chart.dimensions)
        params["sort_by_metric"] = True
    elif chart.viz_type == "dist_bar":
        params["metrics"] = [_metric_param(m) for m in chart.metrics]
        params["groupby"] = list(chart.dimensions)
        params["columns"] = []
    else:
        params["metrics"] = [_metric_param(m) for m in chart.metrics]
        params["groupby"] = list(chart.dimensions)
    if chart.chart_id == "sp_top_countries":
        params["row_limit"] = 10
        params["order_desc"] = True
    return params


def deploy_plan(plan: dict[str, Any], conn: SupersetConnection) -> dict[str, Any]:
    """Create/update database, datasets, charts, dashboards via REST (idempotent)."""
    client = _SupersetRestClient(conn)
    client.login()
    owners = [client.user_id] if client.user_id else []

    sqlalchemy_uri = os.environ.get("SMARTCOMMERCE_BI_SQLALCHEMY_URI", "").strip()
    if not sqlalchemy_uri:
        raise BootstrapError(
            "SMARTCOMMERCE_BI_SQLALCHEMY_URI is required for database create "
            "(bi_superset_reader URI)."
        )

    # --- database ---
    existing_dbs = client.request_json(
        "GET",
        "/api/v1/database/",
        rison=_rison_eq("database_name", conn.database_name),
    )
    db_rows = existing_dbs.get("result") or []
    if db_rows:
        database_id = db_rows[0]["id"]
        db_status = "unchanged"
    else:
        created = client.request_json(
            "POST",
            "/api/v1/database/",
            {
                "database_name": conn.database_name,
                "sqlalchemy_uri": sqlalchemy_uri,
                "expose_in_sqllab": True,
                "allow_ctas": False,
                "allow_cvas": False,
                "allow_dml": False,
                "allow_run_async": False,
                "extra": json.dumps(
                    {
                        "allows_virtual_table_explore": True,
                        "metadata_params": {},
                        "engine_params": {},
                    }
                ),
            },
        )
        database_id = (created.get("id") or (created.get("result") or {}).get("id"))
        if not database_id:
            raise BootstrapError("Database create did not return id")
        db_status = "created"

    dataset_ids: dict[str, int] = {}
    dataset_results: list[dict[str, Any]] = []
    for item in plan["datasets"]:
        key = item["stable_key"]
        found = client.request_json(
            "GET",
            "/api/v1/dataset/",
            rison=_rison_eq("table_name", key),
        )
        rows = found.get("result") or []
        if rows:
            ds_id = rows[0]["id"]
            # Refresh SQL definition for idempotent update of virtual dataset.
            client.request_json(
                "PUT",
                f"/api/v1/dataset/{ds_id}",
                {
                    "table_name": key,
                    "sql": item["sql"],
                    "database_id": database_id,
                    **({"owners": owners} if owners else {}),
                },
            )
            status = "updated"
        else:
            created = client.request_json(
                "POST",
                "/api/v1/dataset/",
                {
                    "database": database_id,
                    "schema": item.get("schema") or None,
                    "table_name": key,
                    "sql": item["sql"],
                    **({"owners": owners} if owners else {}),
                },
            )
            ds_id = created.get("id") or (created.get("result") or {}).get("id")
            if not ds_id:
                raise BootstrapError(f"Dataset create failed for {key}")
            status = "created"
        try:
            client.request_json("PUT", f"/api/v1/dataset/{ds_id}/refresh")
        except BootstrapError:
            # Some builds use POST refresh; ignore if unsupported.
            try:
                client.request_json("POST", f"/api/v1/dataset/{ds_id}/refresh")
            except BootstrapError:
                pass
        dataset_ids[key] = int(ds_id)
        dataset_results.append({"dataset_id": key, "superset_id": int(ds_id), "status": status})

    chart_ids: dict[str, int] = {}
    chart_results: list[dict[str, Any]] = []
    for chart in CHART_SPECS:
        slice_name = f"SC::{chart.chart_id}::{chart.title}"
        ds_numeric = dataset_ids[chart.dataset_id]
        found = client.request_json(
            "GET",
            "/api/v1/chart/",
            rison=_rison_eq("slice_name", slice_name),
        )
        rows = found.get("result") or []
        params = _chart_params(chart, ds_numeric, plan["run_id"])
        payload = {
            "slice_name": slice_name,
            "viz_type": chart.viz_type,
            "datasource_id": ds_numeric,
            "datasource_type": "table",
            "params": json.dumps(params),
            **({"owners": owners} if owners else {}),
        }
        if rows:
            cid = rows[0]["id"]
            client.request_json("PUT", f"/api/v1/chart/{cid}", payload)
            status = "updated"
        else:
            created = client.request_json("POST", "/api/v1/chart/", payload)
            cid = created.get("id") or (created.get("result") or {}).get("id")
            if not cid:
                raise BootstrapError(f"Chart create failed for {chart.chart_id}")
            status = "created"
        chart_ids[chart.chart_id] = int(cid)
        chart_results.append(
            {"chart_id": chart.chart_id, "superset_id": int(cid), "status": status}
        )

    dashboard_results: list[dict[str, Any]] = []
    dashboard_urls: dict[str, str] = {}
    for dash in DASHBOARD_SPECS:
        found = client.request_json(
            "GET",
            "/api/v1/dashboard/",
            rison=_rison_eq("dashboard_title", dash.title),
        )
        rows = found.get("result") or []
        chart_entries: list[tuple[str, int, str]] = []
        for chart_id in dash.chart_ids:
            cid = chart_ids[chart_id]
            chart_entries.append(
                (chart_id, cid, f"SC::{chart_id}::{chart_by_id(chart_id).title}")
            )
        position = build_dashboard_position(
            dashboard_title=dash.title,
            chart_entries=chart_entries,
            dashboard_id=dash.dashboard_id,
        )
        layout_errors = validate_dashboard_position(position)
        if layout_errors:
            raise BootstrapError(
                "Invalid dashboard layout for "
                f"{dash.dashboard_id}: " + "; ".join(layout_errors[:8])
            )
        position_json = json.dumps(position)
        # Superset 4.1.2 UpdateDashboardCommand only syncs Dashboard.slices when
        # json_metadata contains "positions" (see DashboardDAO.set_dash_metadata).
        # Putting charts in position_json alone leaves dashboard_slices empty and
        # the UI shows: "There is no chart definition associated with this component".
        # Ref: https://github.com/apache/superset/issues/32966
        metadata_for_update = {
            "positions": position,
            "timed_refresh_immune_slices": [],
            "expanded_slices": {},
            "refresh_frequency": 0,
            "color_scheme": "",
            "label_colors": {},
            "shared_label_colors": [],
            "color_scheme_domain": [],
            "cross_filters_enabled": False,
        }
        if rows:
            did = rows[0]["id"]
            status = "updated"
        else:
            created = client.request_json(
                "POST",
                "/api/v1/dashboard/",
                {
                    "dashboard_title": dash.title,
                    "slug": f"sc-{dash.dashboard_id.replace('_', '-')}",
                },
            )
            did = created.get("id") or (created.get("result") or {}).get("id")
            if not did:
                raise BootstrapError(f"Dashboard create failed for {dash.dashboard_id}")
            status = "created"
        client.request_json(
            "PUT",
            f"/api/v1/dashboard/{did}",
            {
                "dashboard_title": dash.title,
                "slug": f"sc-{dash.dashboard_id.replace('_', '-')}",
                "position_json": position_json,
                "json_metadata": json.dumps(metadata_for_update),
            },
        )
        associated_payload = client.request_json("GET", f"/api/v1/dashboard/{did}/charts")
        associated_ids = sorted(
            int(item["id"])
            for item in (associated_payload.get("result") or [])
            if isinstance(item, dict) and item.get("id") is not None
        )
        assoc_errs = association_errors(
            layout_chart_ids=chart_ids_from_position(position),
            associated_chart_ids=associated_ids,
            existing_chart_ids=list(chart_ids.values()),
        )
        if assoc_errs:
            raise BootstrapError(
                f"Dashboard {dash.dashboard_id} (id={did}) slice association failed: "
                + "; ".join(assoc_errs)
            )
        url = f"{conn.base_url}/superset/dashboard/{did}/"
        dashboard_urls[dash.dashboard_id] = url
        dashboard_results.append(
            {
                "dashboard_id": dash.dashboard_id,
                "title": dash.title,
                "superset_id": int(did),
                "status": status,
                "url": url,
                "chart_count": len(dash.chart_ids),
                "associated_chart_ids": associated_ids,
            }
        )

    return {
        "status": "deployed",
        "database": {"name": conn.database_name, "id": database_id, "status": db_status},
        "datasets": dataset_results,
        "charts": chart_results,
        "dashboards": dashboard_results,
        "dashboard_urls": dashboard_urls,
        "counts": {
            "datasets": len(dataset_results),
            "charts": len(chart_results),
            "dashboards": len(dashboard_results),
        },
        "run_id": plan["run_id"],
        "safety": {
            "delete_existing": False,
            "modify_foreign_dashboards": False,
            "store_passwords_in_json": False,
        },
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
