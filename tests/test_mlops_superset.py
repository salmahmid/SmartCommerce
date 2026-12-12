"""Unit tests for SmartCommerce Superset BI specs and dry-run validation."""

from __future__ import annotations

import json
import math
import urllib.request
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mlops.superset import bootstrap_dashboards, dashboard_spec, validate_dashboard
from mlops.superset.dashboard_spec import (
    ADDITIVE_MEASURES,
    CHART_SPECS,
    DASHBOARD_SPECS,
    DATASET_SPECS,
    GROUPING_LEVELS,
    MODEL_NAMES,
    NON_ADDITIVE_MEASURES,
    validate_spec_integrity,
)
from mlops.superset.validate_dashboard import (
    DashboardValidationError,
    compute_benchmark_metrics,
    run_dry_validation,
)

ROOT = Path(__file__).resolve().parents[1]
HIST_RUN = ROOT / "data" / "tmp" / "amal_run_5hSVrqrl"


def _write_mini_cube(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "invoice_month": pa.array([None, None, None], type=pa.date32()),
            "country": pa.array([None, "France", "UK"], type=pa.string()),
            "line_category": pa.array([None, None, None], type=pa.string()),
            "grouping_level": pa.array([7, 5, 5], type=pa.int64()),
            "line_count": pa.array([100, 40, 60], type=pa.int64()),
            "invoice_count": pa.array([10, 4, 7], type=pa.int64()),
            "identified_customer_count": pa.array([5, 2, 4], type=pa.int64()),
            "signed_quantity": pa.array([1000, 400, 600], type=pa.int64()),
            "signed_line_amount": pa.array(
                [Decimal("90.0000"), Decimal("40.0000"), Decimal("50.0000")],
                type=pa.decimal128(28, 4),
            ),
            "gross_sales_amount": pa.array(
                [Decimal("100.0000"), Decimal("40.0000"), Decimal("60.0000")],
                type=pa.decimal128(28, 4),
            ),
            "sales_invoice_count": pa.array([8, 3, 5], type=pa.int64()),
            "average_sales_invoice_amount": pa.array(
                [Decimal("12.5000"), Decimal("13.3333"), Decimal("12.0000")],
                type=pa.decimal128(29, 4),
            ),
        }
    )
    pq.write_table(table, path / "part.parquet")


def test_spec_integrity_and_sql_files_exist() -> None:
    assert validate_spec_integrity() == []
    assert len(DATASET_SPECS) >= 7
    assert len(DASHBOARD_SPECS) == 2
    assert len(GROUPING_LEVELS) == 8


def test_chart_dataset_references() -> None:
    dataset_ids = {d.dataset_id for d in DATASET_SPECS}
    for chart in CHART_SPECS:
        assert chart.dataset_id in dataset_ids
        ds = dashboard_spec.dataset_by_id(chart.dataset_id)
        for filt in chart.filters_scope:
            assert filt in ds.allowed_filters
            assert filt not in ds.forbidden_filters


def test_filter_coherence_global_forbids_country() -> None:
    global_ds = dashboard_spec.dataset_by_id("sc_sales_global")
    assert "country" in global_ds.forbidden_filters
    assert "run_id" in global_ds.allowed_filters


def test_additive_vs_non_additive_sets() -> None:
    assert "gross_sales_amount" in ADDITIVE_MEASURES
    assert "identified_customer_count" in NON_ADDITIVE_MEASURES
    assert ADDITIVE_MEASURES.isdisjoint(NON_ADDITIVE_MEASURES)


def test_no_secrets_in_manifests_and_sql() -> None:
    roots = [
        ROOT / "mlops" / "superset" / "datasets",
        ROOT / "mlops" / "superset" / "dashboard_spec.py",
        ROOT / "mlops" / "superset" / "bootstrap_dashboards.py",
    ]
    forbidden = ("PASSWORD=", "SECRET_KEY=", "CHANGE_ME_", "BEGIN RSA")
    for root in roots:
        paths = [root] if root.is_file() else list(root.rglob("*"))
        for path in paths:
            if not path.is_file():
                continue
            text = path.read_text(encoding="utf-8")
            for token in forbidden:
                assert token not in text, f"{token} in {path}"


def test_compute_mae_rmse_r2_wape() -> None:
    actuals = [10.0, 20.0, 30.0]
    preds = [11.0, 18.0, 33.0]
    m = compute_benchmark_metrics(actuals, preds)
    assert m["scored_rows"] == 3
    assert m["MAE"] == pytest.approx(2.0)
    assert m["RMSE"] == pytest.approx(math.sqrt((1 + 4 + 9) / 3))
    mean_a = 20.0
    var = ((10 - mean_a) ** 2 + (20 - mean_a) ** 2 + (30 - mean_a) ** 2) / 3
    mse = (1 + 4 + 9) / 3
    assert m["R2"] == pytest.approx(1 - mse / var)
    assert m["WAPE"] == pytest.approx(6.0 / 60.0)


def test_null_predictions_excluded() -> None:
    m = compute_benchmark_metrics([1.0, 2.0, 3.0], [1.0, None, 5.0])
    assert m["scored_rows"] == 2
    assert m["MAE"] == pytest.approx(1.0)


def test_zero_denominator_wape_and_r2() -> None:
    m = compute_benchmark_metrics([0.0, 0.0], [0.0, 0.0])
    assert m["WAPE"] is None
    assert m["R2"] is None
    assert m["MAE"] == 0.0


def test_empty_scored_rows() -> None:
    m = compute_benchmark_metrics([1.0, 2.0], [None, None])
    assert m["MAE"] is None
    assert m["scored_rows"] == 0


def test_synthetic_cube_global_and_no_double_count(tmp_path: Path) -> None:
    cube_dir = tmp_path / "cube"
    _write_mini_cube(cube_dir)
    table = validate_dashboard._read_cube(cube_dir)
    kpis = validate_dashboard.extract_global_kpis(table)
    assert kpis["gross_sales_amount"] == Decimal("100.0000")
    assert isinstance(kpis["gross_sales_amount"], Decimal)
    guard = validate_dashboard.assert_no_cross_level_double_count(table)
    assert guard["double_count_guard"] == "ok"
    countries = validate_dashboard.country_sales(table)
    assert [c["country"] for c in countries] == ["UK", "France"]
    top = validate_dashboard.top_n_countries(table, 10)
    assert top[0]["country"] == "UK"


def test_run_id_required(tmp_path: Path) -> None:
    with pytest.raises(DashboardValidationError):
        run_dry_validation(tmp_path, "")


def test_bootstrap_dry_run_no_network(monkeypatch: pytest.MonkeyPatch) -> None:
    def _fail(*_a, **_k):  # pragma: no cover
        raise AssertionError("network called")

    monkeypatch.setattr(urllib.request, "urlopen", _fail)
    plan = bootstrap_dashboards.build_deploy_plan("test-run-1")
    assert plan["counts"]["dashboards"] == 2
    assert plan["safety"]["delete_existing"] is False
    serialized = json.dumps(plan)
    assert "password" not in serialized.lower() or "password" in "store_passwords_in_json"
    assert plan["safety"]["store_passwords_in_json"] is False
    assert "{{ run_id }}" not in serialized
    assert "test-run-1" in serialized


def test_bootstrap_writes_manifests() -> None:
    paths = bootstrap_dashboards.write_manifest_files()
    names = {p.name for p in paths}
    assert "sales_performance.json" in names
    assert "sales_forecasting.json" in names
    assert "index.json" in names
    perf = (ROOT / "mlops" / "superset" / "dashboards" / "sales_performance.json").read_text(
        encoding="utf-8"
    )
    assert "not_official_superset_export" in perf
    assert "PASSWORD" not in perf
    assert "CHANGE_ME" not in perf


def test_historical_dry_run_if_artefacts_present() -> None:
    if not HIST_RUN.exists():
        pytest.skip("historical artefacts absent")
    report = run_dry_validation(HIST_RUN, "amal-historical-validation")
    assert report["status"] == "DRY-RUN VALIDATED"
    assert report["global_kpis"]["line_count"] == 1067371
    assert report["global_kpis"]["gross_sales_amount"] == "20972594.5680"
    assert report["global_kpis"]["sales_invoice_count"] == 40077
    assert report["global_kpis"]["identified_customer_count"] == 5942
    assert report["global_kpis"]["average_sales_invoice_amount"] == "523.3075"
    assert report["global_kpis"]["signed_line_amount"] == "19287250.5680"
    assert report["global_kpis"]["signed_quantity"] == 10608492
    assert report["month_count"] == 25
    assert report["country_count"] == 43
    assert report["counts"]["datasets"] == len(DATASET_SPECS)
    assert report["counts"]["charts"] == len(CHART_SPECS)
    assert report["counts"]["dashboards"] == 2
    assert report["next_day_forecast"]["target_date"] == "2011-12-09"
    assert report["selected_by_validation_mae"] == "random_forest"
    cats = {row["line_category"]: row["line_count"] for row in report["category_mix"]}
    assert cats["sale"] == 1041670
    assert cats["cancellation_candidate"] == 19494
    assert cats["adjustment"] == 6207
    for model in MODEL_NAMES:
        assert report["predictions_per_model"][model] == 107
    assert report["next_day_forecast"]["prediction"] == pytest.approx(70285.66812508549)
    assert report["top10_countries_by_gross_sales"][0]["country"] == "United Kingdom"


def test_cli_dry_run_requires_flag(tmp_path: Path) -> None:
    rc = validate_dashboard.main(["--run-dir", str(tmp_path), "--run-id", "x"])
    assert rc == 2


def test_benchmark_final_separation_in_specs() -> None:
    forecast_charts = [c for c in CHART_SPECS if c.dashboard_id == "sales_forecasting"]
    assert any(c.dataset_id == "sc_next_day_forecast" for c in forecast_charts)
    assert any(c.dataset_id == "sc_ml_benchmark_metrics" for c in forecast_charts)
    next_sql = dashboard_spec.load_dataset_sql("sc_next_day_forecast")
    assert "bi.next_day_forecast" in next_sql
    assert "70285" not in next_sql


def test_position_rejects_chart_as_direct_grid_child() -> None:
    """Regression for TypeError reading 'width' on dashboard CHART render."""
    broken = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {
            "type": "GRID",
            "id": "GRID_ID",
            "children": ["CHART-1"],
            "parents": ["ROOT_ID"],
        },
        "CHART-1": {
            "type": "CHART",
            "id": "CHART-1",
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID"],
            "meta": {"chartId": 1, "width": 12, "height": 50, "sliceName": "x"},
        },
    }
    errors = bootstrap_dashboards.validate_dashboard_position(broken)
    assert any("direct GRID child" in e for e in errors)
    assert any("ROW-*" in e for e in errors)


def test_position_builder_wraps_charts_in_rows() -> None:
    position = bootstrap_dashboards.build_dashboard_position(
        dashboard_title="SmartCommerce — Sales Performance",
        chart_entries=[
            ("sp_kpi_lines", 5, "SC::sp_kpi_lines::Total lines"),
            ("sp_monthly_gross", 8, "SC::sp_monthly_gross::Monthly proposed gross sales"),
        ],
    )
    assert bootstrap_dashboards.validate_dashboard_position(position) == []
    assert position["HEADER_ID"]["meta"]["text"].startswith("SmartCommerce")
    assert all(
        position[child]["type"] == "ROW" for child in position["GRID_ID"]["children"]
    )
    chart = position["CHART-5"]
    assert chart["meta"]["width"] == 12
    assert chart["meta"]["height"] == 50
    assert chart["meta"]["chartId"] == 5
    assert any(p.startswith("ROW-") for p in chart["parents"])
    assert "ROW-sp_kpi_lines" in position["GRID_ID"]["children"]


def test_chart_ids_from_position_lists_layout_refs_only() -> None:
    """position_json chartId refs are NOT proof of dashboard.slices links (#32966)."""
    position = bootstrap_dashboards.build_dashboard_position(
        dashboard_title="SmartCommerce — Sales Forecasting",
        chart_entries=[
            ("sf_next_day", 17, "SC::sf_next_day::Final model next-day forecast"),
            ("sf_selected_model", 18, "SC::sf_selected_model::Selected model"),
        ],
    )
    assert bootstrap_dashboards.chart_ids_from_position(position) == [17, 18]


def test_association_errors_detect_missing_dashboard_slices() -> None:
    """Regression: layout refs without Dashboard.slices ⇒ UI missing chart definition."""
    layout = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13]
    assert bootstrap_dashboards.association_errors(
        layout_chart_ids=layout,
        associated_chart_ids=[],
        existing_chart_ids=layout,
    ) == [
        "dashboard.slices missing chart ids referenced by layout: "
        + ",".join(str(i) for i in layout)
    ]
    assert (
        bootstrap_dashboards.association_errors(
            layout_chart_ids=layout,
            associated_chart_ids=layout,
            existing_chart_ids=layout,
        )
        == []
    )
    assert bootstrap_dashboards.association_errors(
        layout_chart_ids=[14, 15],
        associated_chart_ids=[14, 15, 99],
        existing_chart_ids=[14, 15],
    ) == ["dashboard.slices has unexpected chart ids not in layout: 99"]


def test_selected_model_uses_raw_table_not_numeric_big_number() -> None:
    """model_name is text; Big Number cannot render it. Read the live forecast row."""
    chart = next(c for c in CHART_SPECS if c.chart_id == "sf_selected_model")
    assert chart.viz_type == "table"
    params = bootstrap_dashboards._chart_params(chart, 8, "amal-historical-validation")
    assert params["query_mode"] == "raw"
    assert params["all_columns"] == ["model_name"]
    assert params["metrics"] == []
    assert params["time_range"] == "No filter"


def test_timeseries_groupby_excludes_x_axis() -> None:
    """ECharts timeseries concatenates x_axis + groupby; duplicates fail Chart Data."""
    monthly = next(c for c in CHART_SPECS if c.chart_id == "sp_monthly_gross")
    monthly_params = bootstrap_dashboards._chart_params(monthly, 2, "amal-historical-validation")
    assert monthly_params["x_axis"] == "invoice_month"
    assert "invoice_month" not in monthly_params["groupby"]
    forecast = next(c for c in CHART_SPECS if c.chart_id == "sf_actual_vs_pred")
    forecast_params = bootstrap_dashboards._chart_params(forecast, 6, "amal-historical-validation")
    assert forecast_params["x_axis"] == "target_date"
    assert forecast_params["groupby"] == ["model_name"]


def test_table_charts_use_explicit_aggregate_mode() -> None:
    """Unset query_mode + all_columns concatenates groupby/metrics and duplicates labels."""
    chart = next(c for c in CHART_SPECS if c.chart_id == "sp_country_table")
    params = bootstrap_dashboards._chart_params(chart, 3, "amal-historical-validation")
    assert params["query_mode"] == "aggregate"
    assert "all_columns" not in params
    assert params["groupby"] == ["country"]


def test_pie_sets_metric_and_top_countries_uses_dist_bar() -> None:
    pie = next(c for c in CHART_SPECS if c.chart_id == "sp_category_mix")
    pie_params = bootstrap_dashboards._chart_params(pie, 4, "amal-historical-validation")
    assert pie_params["metric"]["column"]["column_name"] == "line_count"
    bar = next(c for c in CHART_SPECS if c.chart_id == "sp_top_countries")
    assert bar.viz_type == "dist_bar"
    bar_params = bootstrap_dashboards._chart_params(bar, 3, "amal-historical-validation")
    assert bar_params["groupby"] == ["country"]
    assert bar_params["row_limit"] == 10


def test_compact_layout_keeps_row_parents_and_width_budget() -> None:
    entries = [
        (c.chart_id, idx, f"SC::{c.chart_id}::{c.title}")
        for idx, c in enumerate(
            [c for c in CHART_SPECS if c.dashboard_id == "sales_performance"], start=1
        )
    ]
    position = bootstrap_dashboards.build_dashboard_position(
        dashboard_title="SmartCommerce — Sales Performance",
        chart_entries=entries,
        dashboard_id="sales_performance",
    )
    assert bootstrap_dashboards.validate_dashboard_position(position) == []
    first_row = position["GRID_ID"]["children"][0]
    widths = [
        position[cid]["meta"]["width"] for cid in position[first_row]["children"]
    ]
    assert widths == [4, 4, 4]
    assert all(
        any(p.startswith("ROW-") for p in position[cid]["parents"])
        for cid in position
        if isinstance(position[cid], dict) and position[cid].get("type") == "CHART"
    )
