"""Validate SmartCommerce BI dashboard specs against historical artefacts (dry-run).

No Superset, no PostgreSQL, no Spark, no network.
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path
from typing import Any

import pyarrow.compute as pc
import pyarrow.dataset as ds

from mlops.superset.dashboard_spec import (
    ADDITIVE_MEASURES,
    CHART_SPECS,
    DASHBOARD_SPECS,
    DATASET_SPECS,
    GROUPING_LEVELS,
    KPI_DEFINITIONS,
    MODEL_NAMES,
    NON_ADDITIVE_MEASURES,
    RUN_ID_SELECTION_POLICY,
    validate_spec_integrity,
)

EXPECTED_LEVEL_COUNTS = {
    0: 949,
    1: 594,
    2: 75,
    3: 25,
    4: 90,
    5: 43,
    6: 3,
    7: 1,
}


class DashboardValidationError(ValueError):
    """Raised when dashboard dry-run validation fails."""


def _read_cube(cube_dir: Path):
    if not cube_dir.exists():
        raise DashboardValidationError(f"Missing cube directory: {cube_dir}")
    return ds.dataset(str(cube_dir), format="parquet").to_table()


def _filter_level(table, level: int):
    return table.filter(pc.equal(table["grouping_level"], level))


def _row_dict(table, index: int = 0) -> dict[str, Any]:
    return {name: table.column(name)[index].as_py() for name in table.column_names}


def extract_global_kpis(cube_table) -> dict[str, Any]:
    global_tbl = _filter_level(cube_table, 7)
    if global_tbl.num_rows != 1:
        raise DashboardValidationError(
            f"Expected exactly 1 global row (level 7), got {global_tbl.num_rows}"
        )
    row = _row_dict(global_tbl)
    for dim in ("invoice_month", "country", "line_category"):
        if row.get(dim) is not None:
            raise DashboardValidationError(f"Global row has non-null dimension {dim}")
    return {
        "gross_sales_amount": row["gross_sales_amount"],
        "sales_invoice_count": row["sales_invoice_count"],
        "identified_customer_count": row["identified_customer_count"],
        "average_sales_invoice_amount": row["average_sales_invoice_amount"],
        "line_count": row["line_count"],
        "signed_line_amount": row["signed_line_amount"],
        "signed_quantity": row["signed_quantity"],
        "invoice_count": row["invoice_count"],
    }


def assert_no_cross_level_double_count(cube_table) -> dict[str, Any]:
    """Summing gross_sales across all levels must not equal the global KPI."""
    global_kpi = extract_global_kpis(cube_table)["gross_sales_amount"]
    total_all_levels = Decimal("0")
    for i in range(cube_table.num_rows):
        value = cube_table.column("gross_sales_amount")[i].as_py()
        if value is not None:
            total_all_levels += value if isinstance(value, Decimal) else Decimal(str(value))
    if total_all_levels == global_kpi:
        raise DashboardValidationError(
            "Cross-level gross_sales sum equals global — double-count risk undetected"
        )
    return {
        "global_gross_sales_amount": str(global_kpi),
        "sum_all_levels_gross_sales_amount": str(total_all_levels),
        "double_count_guard": "ok",
    }


def monthly_sales(cube_table) -> list[dict[str, Any]]:
    monthly = _filter_level(cube_table, 3)
    rows = [_row_dict(monthly, i) for i in range(monthly.num_rows)]
    rows.sort(key=lambda r: r["invoice_month"] or "")
    return rows


def country_sales(cube_table) -> list[dict[str, Any]]:
    countries = _filter_level(cube_table, 5)
    rows = [_row_dict(countries, i) for i in range(countries.num_rows)]
    rows.sort(
        key=lambda r: r["gross_sales_amount"]
        if r["gross_sales_amount"] is not None
        else Decimal("-1"),
        reverse=True,
    )
    return rows


def category_mix(cube_table) -> list[dict[str, Any]]:
    cats = _filter_level(cube_table, 6)
    return [_row_dict(cats, i) for i in range(cats.num_rows)]


def top_n_countries(cube_table, n: int = 10) -> list[dict[str, Any]]:
    return [
        {
            "country": row["country"],
            "gross_sales_amount": row["gross_sales_amount"],
            "line_count": row["line_count"],
        }
        for row in country_sales(cube_table)[:n]
    ]


def compute_benchmark_metrics(
    actuals: list[float], predictions: list[float | None]
) -> dict[str, float | None]:
    """Reproduce analytics_ml.forecast.metrics rules without Spark.

    Rows with prediction IS NULL are excluded (Spark avg skips null errors).
    R2 uses population variance of actuals on scored rows.
    WAPE is a ratio (not percent).
    """
    pairs = [
        (float(actual), float(pred))
        for actual, pred in zip(actuals, predictions)
        if pred is not None
    ]
    if not pairs:
        return {"MAE": None, "RMSE": None, "R2": None, "WAPE": None, "scored_rows": 0}

    n = len(pairs)
    abs_err = [abs(a - p) for a, p in pairs]
    sq_err = [(a - p) ** 2 for a, p in pairs]
    mae = sum(abs_err) / n
    mse = sum(sq_err) / n
    rmse = math.sqrt(mse)
    mean_a = sum(a for a, _ in pairs) / n
    var_pop = sum((a - mean_a) ** 2 for a, _ in pairs) / n
    r2 = None if var_pop == 0 else 1 - (mse / var_pop)
    abs_actual = sum(abs(a) for a, _ in pairs)
    wape = None if abs_actual == 0 else sum(abs_err) / abs_actual
    return {
        "MAE": mae,
        "RMSE": rmse,
        "R2": r2,
        "WAPE": wape,
        "scored_rows": n,
    }


def load_predictions(run_dir: Path) -> dict[str, list[dict[str, Any]]]:
    root = run_dir / "ml" / "test_predictions"
    out: dict[str, list[dict[str, Any]]] = {}
    for model in MODEL_NAMES:
        path = root / model
        if not path.exists():
            raise DashboardValidationError(f"Missing predictions for {model}: {path}")
        table = ds.dataset(str(path), format="parquet").to_table()
        rows = []
        for i in range(table.num_rows):
            rows.append(
                {
                    "target_date": table.column("target_date")[i].as_py(),
                    "actual": table.column("actual")[i].as_py(),
                    "prediction": table.column("prediction")[i].as_py(),
                }
            )
        out[model] = rows
    return out


def load_metrics_json(run_dir: Path) -> dict[str, Any]:
    path = run_dir / "ml" / "metrics.json"
    if not path.is_file():
        raise DashboardValidationError(f"Missing metrics.json: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def compare_test_metrics(
    recomputed: dict[str, dict[str, float | None]],
    reference: dict[str, Any],
    *,
    abs_tol: float = 1e-9,
    rel_tol: float = 1e-12,
) -> list[dict[str, Any]]:
    """Compare recalculated TEST metrics to metrics.json with justified float tolerance."""
    gaps: list[dict[str, Any]] = []
    for model in MODEL_NAMES:
        ref = reference.get(model) or {}
        got = recomputed[model]
        for key in ("MAE", "RMSE", "R2", "WAPE"):
            r = ref.get(key)
            g = got.get(key)
            if r is None and g is None:
                continue
            if r is None or g is None:
                gaps.append({"model": model, "metric": key, "ref": r, "got": g})
                continue
            if not math.isclose(float(g), float(r), rel_tol=rel_tol, abs_tol=abs_tol):
                gaps.append(
                    {
                        "model": model,
                        "metric": key,
                        "ref": r,
                        "got": g,
                        "abs_delta": abs(float(g) - float(r)),
                    }
                )
    return gaps


def validate_chart_dataset_filters() -> None:
    errors = validate_spec_integrity()
    # Strengthen filter subset checks
    for chart in CHART_SPECS:
        from mlops.superset.dashboard_spec import dataset_by_id

        ds_spec = dataset_by_id(chart.dataset_id)
        for filt in chart.filters_scope:
            if filt not in ds_spec.allowed_filters:
                errors.append(
                    f"chart {chart.chart_id}: filter {filt} not in allowed_filters "
                    f"for {ds_spec.dataset_id}"
                )
            if filt in ds_spec.forbidden_filters:
                errors.append(
                    f"chart {chart.chart_id}: forbidden filter {filt} on {ds_spec.dataset_id}"
                )
    if errors:
        raise DashboardValidationError("Spec integrity failures:\n- " + "\n- ".join(errors))


def _jsonable(value: Any) -> Any:
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, Path):
        return str(value)
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()
        except Exception:
            return str(value)
    return value


def run_dry_validation(run_dir: Path, run_id: str) -> dict[str, Any]:
    if not run_id or not str(run_id).strip():
        raise DashboardValidationError("run_id is required (explicit selection only)")
    run_id = str(run_id).strip()
    run_dir = Path(run_dir)
    if not run_dir.exists():
        raise DashboardValidationError(f"Missing run directory: {run_dir}")

    validate_chart_dataset_filters()

    cube = _read_cube(run_dir / "cube")
    level_counts = Counter(cube.column("grouping_level").to_pylist())
    for level, expected in EXPECTED_LEVEL_COUNTS.items():
        if level_counts.get(level) != expected:
            raise DashboardValidationError(
                f"grouping_level {level}: expected {expected} rows, got {level_counts.get(level)}"
            )
    if set(level_counts) - set(GROUPING_LEVELS):
        raise DashboardValidationError(f"Unexpected grouping levels: {sorted(level_counts)}")

    kpis = extract_global_kpis(cube)
    for key, value in kpis.items():
        if key.endswith("_amount") or key == "average_sales_invoice_amount":
            if value is not None and not isinstance(value, Decimal):
                raise DashboardValidationError(f"KPI {key} must remain Decimal, got {type(value)}")

    double_guard = assert_no_cross_level_double_count(cube)
    months = monthly_sales(cube)
    countries = country_sales(cube)
    categories = category_mix(cube)
    top10 = top_n_countries(cube, 10)

    predictions = load_predictions(run_dir)
    metrics_payload = load_metrics_json(run_dir)
    recomputed: dict[str, dict[str, float | None]] = {}
    pred_counts: dict[str, int] = {}
    null_pred_counts: dict[str, int] = {}
    for model, rows in predictions.items():
        pred_counts[model] = len(rows)
        null_pred_counts[model] = sum(1 for r in rows if r["prediction"] is None)
        recomputed[model] = compute_benchmark_metrics(
            [float(r["actual"]) for r in rows],
            [r["prediction"] for r in rows],
        )

    gaps = compare_test_metrics(recomputed, metrics_payload.get("test") or {})
    if gaps:
        raise DashboardValidationError(
            "Recalculated TEST metrics diverge from metrics.json: "
            + json.dumps(gaps, default=str)
        )

    next_day = metrics_payload.get("next_day") or {}
    selected = metrics_payload.get("selected_by_validation_mae")
    if selected != "random_forest":
        # Historical run is expected to select RF; still report whatever is in JSON.
        pass
    if not next_day.get("target_date") or next_day.get("prediction") is None:
        raise DashboardValidationError("next_day forecast missing in metrics.json")

    # Ensure charts reference existing datasets and dashboards list charts.
    chart_ids = {c.chart_id for c in CHART_SPECS}
    for dash in DASHBOARD_SPECS:
        missing = [cid for cid in dash.chart_ids if cid not in chart_ids]
        if missing:
            raise DashboardValidationError(f"Dashboard {dash.dashboard_id} missing charts {missing}")

    report = {
        "status": "DRY-RUN VALIDATED",
        "mode": "dry-run",
        "run_dir": str(run_dir),
        "run_id": run_id,
        "run_id_selection": RUN_ID_SELECTION_POLICY,
        "note": (
            "Local artefact validation only. Not a Superset render test. "
            "Not a PostgreSQL connectivity test."
        ),
        "grouping_level_counts": dict(sorted(level_counts.items())),
        "global_kpis": {k: _jsonable(v) for k, v in kpis.items()},
        "double_count_guard": double_guard,
        "month_count": len(months),
        "country_count": len(countries),
        "top10_countries_by_gross_sales": [
            {k: _jsonable(v) for k, v in row.items()} for row in top10
        ],
        "category_mix": [
            {
                "line_category": row["line_category"],
                "line_count": row["line_count"],
                "gross_sales_amount": _jsonable(row["gross_sales_amount"]),
            }
            for row in categories
        ],
        "predictions_per_model": pred_counts,
        "null_predictions_per_model": null_pred_counts,
        "benchmark_test_metrics_recomputed": {
            model: {k: _jsonable(v) for k, v in vals.items()}
            for model, vals in recomputed.items()
        },
        "benchmark_test_metrics_reference_gaps": gaps,
        "selected_by_validation_mae": selected,
        "next_day_forecast": {
            "model_name": selected,
            "target_date": _jsonable(next_day.get("target_date")),
            "prediction": next_day.get("prediction"),
            "note": "Historical Online Retail II date — not December 2026",
        },
        "periods_from_metrics_json_only": metrics_payload.get("periods"),
        "periods_in_postgres": False,
        "validation_metrics_in_postgres": False,
        "kpi_definitions": [
            {
                "key": k.key,
                "label": k.label,
                "column": k.column,
                "additive": k.additive,
            }
            for k in KPI_DEFINITIONS
        ],
        "additive_measures": sorted(ADDITIVE_MEASURES),
        "non_additive_measures": sorted(NON_ADDITIVE_MEASURES),
        "datasets_prepared": [d.dataset_id for d in DATASET_SPECS],
        "charts_prepared": [c.chart_id for c in CHART_SPECS],
        "dashboards_prepared": [
            {"dashboard_id": d.dashboard_id, "title": d.title, "charts": list(d.chart_ids)}
            for d in DASHBOARD_SPECS
        ],
        "counts": {
            "datasets": len(DATASET_SPECS),
            "charts": len(CHART_SPECS),
            "dashboards": len(DASHBOARD_SPECS),
        },
    }
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True, help="Explicit published run_id (required)")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate artefacts locally without Superset/PostgreSQL/network",
    )
    args = parser.parse_args(argv)
    if not args.dry_run:
        print(
            "ERROR: only --dry-run is supported until Superset runtime validation",
            file=sys.stderr,
        )
        return 2
    try:
        report = run_dry_validation(args.run_dir, args.run_id)
    except DashboardValidationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
