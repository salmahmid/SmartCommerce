"""Internal SmartCommerce Superset dashboard specification (not an official import format).

Status: IMPLEMENTED — SUPERSET IMPORT VALIDATION PENDING

JSON under dashboards/ is a project-owned manifest consumed by bootstrap_dashboards.
It is NOT claimed to be Apache Superset's native export/import bundle format.
REST payload shapes for charts remain PROPOSED until validated against apache/superset:4.0.2.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

PACKAGE_DIR = Path(__file__).resolve().parent
DATASETS_DIR = PACKAGE_DIR / "datasets"
DASHBOARDS_DIR = PACKAGE_DIR / "dashboards"
CHARTS_DIR = PACKAGE_DIR / "charts"

# Spark CUBE grouping_id bits: month=4, country=2, category=1 (Soumia contract).
GROUPING_LEVELS: dict[int, str] = {
    0: "month × country × category",
    1: "month × country",
    2: "month × category",
    3: "month",
    4: "country × category",
    5: "country",
    6: "category",
    7: "global",
}

DATASET_LEVELS: dict[str, int] = {
    "sc_sales_global": 7,
    "sc_sales_monthly": 3,
    "sc_sales_by_country": 5,
    "sc_sales_by_category": 6,
    "sc_sales_month_country": 1,
}

MODEL_NAMES = ("seasonal_lag_7", "linear_regression", "random_forest")

# Additive measures may be summed within a single grouping_level + single run_id.
ADDITIVE_MEASURES = frozenset(
    {
        "line_count",
        "signed_quantity",
        "signed_line_amount",
        "gross_sales_amount",
    }
)

# Distinct-style / ratio measures — never sum across groups or average blindly.
NON_ADDITIVE_MEASURES = frozenset(
    {
        "invoice_count",
        "identified_customer_count",
        "sales_invoice_count",
        "average_sales_invoice_amount",
    }
)

RUN_ID_SELECTION_POLICY = (
    "explicit_only",
    "Schema bi.* has no published_at / completeness flag. "
    "Alphabetical max(run_id) is forbidden. "
    "Operators must pass --run-id for a fully published BI run. "
    "Collective proposal: bi.publication_registry(run_id, published_at, status, source_run_dir).",
)


@dataclass(frozen=True)
class KpiDefinition:
    key: str
    label: str
    column: str
    grouping_level: int
    unit: str
    additive: bool
    notes: str


KPI_DEFINITIONS: tuple[KpiDefinition, ...] = (
    KpiDefinition(
        "gross_sales_gbp",
        "Proposed gross sales (GBP)",
        "gross_sales_amount",
        7,
        "GBP",
        True,
        "Sum of sale line amounts only. Not signed net revenue.",
    ),
    KpiDefinition(
        "sales_invoice_count",
        "Sales invoice count",
        "sales_invoice_count",
        7,
        "count",
        False,
        "Distinct sale invoices at global grain.",
    ),
    KpiDefinition(
        "identified_customers",
        "Identified customers",
        "identified_customer_count",
        7,
        "count",
        False,
        "Distinct non-null customer_id at global grain.",
    ),
    KpiDefinition(
        "avg_sales_invoice",
        "Average sales invoice (GBP)",
        "average_sales_invoice_amount",
        7,
        "GBP",
        False,
        "gross_sales_amount / sales_invoice_count at global grain. Never average monthly averages.",
    ),
    KpiDefinition(
        "line_count",
        "Total lines",
        "line_count",
        7,
        "count",
        True,
        "All line categories.",
    ),
    KpiDefinition(
        "signed_line_amount",
        "Signed transaction amount (GBP, PROPOSED)",
        "signed_line_amount",
        7,
        "GBP",
        True,
        "Not validated net accounting revenue / CA net comptable.",
    ),
    KpiDefinition(
        "signed_quantity",
        "Signed quantity",
        "signed_quantity",
        7,
        "units",
        True,
        "Signed quantity across categories.",
    ),
)


@dataclass(frozen=True)
class DatasetSpec:
    dataset_id: str
    sql_file: str
    grouping_level: int | None
    dimensions: tuple[str, ...]
    allowed_filters: tuple[str, ...]
    forbidden_filters: tuple[str, ...]
    description: str


DATASET_SPECS: tuple[DatasetSpec, ...] = (
    DatasetSpec(
        "sc_sales_global",
        "sales_global.sql",
        7,
        (),
        ("run_id",),
        ("invoice_month", "country", "line_category"),
        "Global totals for KPI cards.",
    ),
    DatasetSpec(
        "sc_sales_monthly",
        "sales_monthly.sql",
        3,
        ("invoice_month",),
        ("run_id", "invoice_month"),
        ("country", "line_category"),
        "Monthly evolution.",
    ),
    DatasetSpec(
        "sc_sales_by_country",
        "sales_by_country.sql",
        5,
        ("country",),
        ("run_id", "country"),
        ("invoice_month", "line_category"),
        "Country ranking and table.",
    ),
    DatasetSpec(
        "sc_sales_by_category",
        "sales_by_category.sql",
        6,
        ("line_category",),
        ("run_id", "line_category"),
        ("invoice_month", "country"),
        "Category mix (line_count / gross).",
    ),
    DatasetSpec(
        "sc_sales_month_country",
        "sales_month_country.sql",
        1,
        ("invoice_month", "country"),
        ("run_id", "invoice_month", "country"),
        ("line_category",),
        "Month × country analysis.",
    ),
    DatasetSpec(
        "sc_ml_predictions",
        "ml_predictions.sql",
        None,
        ("model_name", "target_date"),
        ("run_id", "model_name"),
        (),
        "Benchmark test actual vs prediction.",
    ),
    DatasetSpec(
        "sc_ml_benchmark_metrics",
        "ml_benchmark_metrics.sql",
        None,
        ("model_name",),
        ("run_id", "model_name"),
        (),
        "Test MAE/RMSE/R2/WAPE recalculated from bi.ml_predictions.",
    ),
    DatasetSpec(
        "sc_next_day_forecast",
        "next_day_forecast.sql",
        None,
        (),
        ("run_id",),
        (),
        "Final model next-day forecast row.",
    ),
)


@dataclass(frozen=True)
class ChartSpec:
    chart_id: str
    title: str
    dataset_id: str
    viz_type: str
    dashboard_id: str
    metrics: tuple[str, ...]
    dimensions: tuple[str, ...]
    filters_scope: tuple[str, ...]
    notes: str
    params_status: str = "PROPOSED — SUPERSET IMPORT VALIDATION PENDING"


CHART_SPECS: tuple[ChartSpec, ...] = (
    # Sales Performance
    ChartSpec(
        "sp_kpi_gross_sales",
        "Proposed gross sales (GBP)",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("gross_sales_amount",),
        (),
        ("run_id",),
        "Global grain only; filters other than run_id must not recompute this card.",
    ),
    ChartSpec(
        "sp_kpi_sales_invoices",
        "Sales invoice count",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("sales_invoice_count",),
        (),
        ("run_id",),
        "Non-additive distinct count at global grain.",
    ),
    ChartSpec(
        "sp_kpi_customers",
        "Identified customers",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("identified_customer_count",),
        (),
        ("run_id",),
        "Non-additive.",
    ),
    ChartSpec(
        "sp_kpi_avg_basket",
        "Average sales invoice (GBP)",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("average_sales_invoice_amount",),
        (),
        ("run_id",),
        "Do not average monthly baskets.",
    ),
    ChartSpec(
        "sp_kpi_lines",
        "Total lines",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("line_count",),
        (),
        ("run_id",),
        "Global line_count.",
    ),
    ChartSpec(
        "sp_kpi_signed_amount",
        "Signed transaction amount (PROPOSED)",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("signed_line_amount",),
        (),
        ("run_id",),
        "Never label as validated net CA.",
    ),
    ChartSpec(
        "sp_kpi_signed_qty",
        "Signed quantity",
        "sc_sales_global",
        "big_number_total",
        "sales_performance",
        ("signed_quantity",),
        (),
        ("run_id",),
        "Global signed quantity.",
    ),
    ChartSpec(
        "sp_monthly_gross",
        "Monthly proposed gross sales",
        "sc_sales_monthly",
        "echarts_timeseries_line",
        "sales_performance",
        ("gross_sales_amount",),
        ("invoice_month",),
        ("run_id", "invoice_month"),
        "Level 3 only.",
    ),
    ChartSpec(
        "sp_monthly_lines",
        "Monthly line count",
        "sc_sales_monthly",
        "echarts_timeseries_line",
        "sales_performance",
        ("line_count",),
        ("invoice_month",),
        ("run_id", "invoice_month"),
        "Level 3 only.",
    ),
    ChartSpec(
        "sp_top_countries",
        "Top 10 countries by proposed gross sales",
        "sc_sales_by_country",
        "bar",
        "sales_performance",
        ("gross_sales_amount",),
        ("country",),
        ("run_id", "country"),
        "Sort desc, limit 10 in chart params (PROPOSED).",
    ),
    ChartSpec(
        "sp_category_mix",
        "Lines by category",
        "sc_sales_by_category",
        "pie",
        "sales_performance",
        ("line_count",),
        ("line_category",),
        ("run_id", "line_category"),
        "Level 6 only.",
    ),
    ChartSpec(
        "sp_country_table",
        "Country performance table",
        "sc_sales_by_country",
        "table",
        "sales_performance",
        (
            "gross_sales_amount",
            "signed_line_amount",
            "line_count",
            "sales_invoice_count",
            "identified_customer_count",
        ),
        ("country",),
        ("run_id", "country"),
        "Do not sum distinct columns across filtered countries for a fake global.",
    ),
    ChartSpec(
        "sp_month_country",
        "Monthly performance by country",
        "sc_sales_month_country",
        "table",
        "sales_performance",
        ("gross_sales_amount", "line_count", "sales_invoice_count"),
        ("invoice_month", "country"),
        ("run_id", "invoice_month", "country"),
        "Level 1 grain.",
    ),
    # Sales Forecasting
    ChartSpec(
        "sf_actual_vs_pred",
        "Daily actual vs predicted (test)",
        "sc_ml_predictions",
        "echarts_timeseries_line",
        "sales_forecasting",
        ("actual", "prediction"),
        ("target_date", "model_name"),
        ("run_id", "model_name"),
        "Benchmark test series only.",
    ),
    ChartSpec(
        "sf_model_comparison",
        "Benchmark model comparison (test metrics)",
        "sc_ml_benchmark_metrics",
        "table",
        "sales_forecasting",
        ("mae", "rmse", "r2", "wape", "scored_rows"),
        ("model_name",),
        ("run_id", "model_name"),
        "Recalculated from predictions; WAPE stored as ratio, display as %.",
    ),
    ChartSpec(
        "sf_absolute_errors",
        "Absolute errors over test dates",
        "sc_ml_predictions",
        "echarts_timeseries_line",
        "sales_forecasting",
        ("absolute_error",),
        ("target_date", "model_name"),
        ("run_id", "model_name"),
        "NULL prediction => NULL absolute_error.",
    ),
    ChartSpec(
        "sf_next_day",
        "Final model next-day forecast",
        "sc_next_day_forecast",
        "table",
        "sales_forecasting",
        ("prediction",),
        ("model_name", "target_date"),
        ("run_id",),
        "Historical target_date from bi.next_day_forecast.",
    ),
    ChartSpec(
        "sf_selected_model",
        "Selected model (validation MAE)",
        "sc_next_day_forecast",
        "big_number_total",
        "sales_forecasting",
        ("model_name",),
        (),
        ("run_id",),
        "model_name on next_day_forecast equals selected_by_validation_mae from publish.",
    ),
)


@dataclass(frozen=True)
class DashboardSpec:
    dashboard_id: str
    title: str
    chart_ids: tuple[str, ...]
    description: str


DASHBOARD_SPECS: tuple[DashboardSpec, ...] = (
    DashboardSpec(
        "sales_performance",
        "SmartCommerce — Sales Performance",
        tuple(c.chart_id for c in CHART_SPECS if c.dashboard_id == "sales_performance"),
        "Commercial KPIs from a single BI run_id and dedicated cube levels.",
    ),
    DashboardSpec(
        "sales_forecasting",
        "SmartCommerce — Sales Forecasting",
        tuple(c.chart_id for c in CHART_SPECS if c.dashboard_id == "sales_forecasting"),
        "Benchmark test predictions vs final next-day forecast row.",
    ),
)


def dataset_by_id(dataset_id: str) -> DatasetSpec:
    for spec in DATASET_SPECS:
        if spec.dataset_id == dataset_id:
            return spec
    raise KeyError(f"Unknown dataset_id: {dataset_id}")


def chart_by_id(chart_id: str) -> ChartSpec:
    for spec in CHART_SPECS:
        if spec.chart_id == chart_id:
            return spec
    raise KeyError(f"Unknown chart_id: {chart_id}")


def load_dataset_sql(dataset_id: str) -> str:
    spec = dataset_by_id(dataset_id)
    path = DATASETS_DIR / spec.sql_file
    if not path.is_file():
        raise FileNotFoundError(path)
    return path.read_text(encoding="utf-8")


def render_dataset_sql(dataset_id: str, run_id: str) -> str:
    """Substitute the mandatory run_id placeholder for local checks / future deploy."""
    if not run_id or not str(run_id).strip():
        raise ValueError("run_id is required")
    if "'" in run_id or ";" in run_id or "--" in run_id:
        raise ValueError("run_id contains forbidden characters")
    sql = load_dataset_sql(dataset_id)
    return sql.replace("{{ run_id }}", run_id.replace("'", "''"))


def manifest_dict() -> dict[str, Any]:
    return {
        "format": "smartcommerce_superset_manifest_v1",
        "not_official_superset_export": True,
        "run_id_selection": RUN_ID_SELECTION_POLICY,
        "grouping_levels": GROUPING_LEVELS,
        "kpis": [asdict(k) for k in KPI_DEFINITIONS],
        "datasets": [asdict(d) for d in DATASET_SPECS],
        "charts": [asdict(c) for c in CHART_SPECS],
        "dashboards": [asdict(d) for d in DASHBOARD_SPECS],
    }


def validate_spec_integrity() -> list[str]:
    """Return list of integrity errors (empty if OK)."""
    errors: list[str] = []
    dataset_ids = {d.dataset_id for d in DATASET_SPECS}
    chart_ids = {c.chart_id for c in CHART_SPECS}
    dashboard_ids = {d.dashboard_id for d in DASHBOARD_SPECS}
    for chart in CHART_SPECS:
        if chart.dataset_id not in dataset_ids:
            errors.append(f"chart {chart.chart_id} references missing dataset {chart.dataset_id}")
        else:
            ds = dataset_by_id(chart.dataset_id)
            for filt in chart.filters_scope:
                if filt not in ds.allowed_filters:
                    errors.append(
                        f"chart {chart.chart_id} filter {filt} not allowed on {ds.dataset_id}"
                    )
                if filt in ds.forbidden_filters:
                    errors.append(
                        f"chart {chart.chart_id} uses forbidden filter {filt} on {ds.dataset_id}"
                    )
        if chart.dashboard_id not in dashboard_ids:
            errors.append(f"chart {chart.chart_id} orphan dashboard {chart.dashboard_id}")
    for dash in DASHBOARD_SPECS:
        for cid in dash.chart_ids:
            if cid not in chart_ids:
                errors.append(f"dashboard {dash.dashboard_id} missing chart {cid}")
    for ds in DATASET_SPECS:
        path = DATASETS_DIR / ds.sql_file
        if not path.is_file():
            errors.append(f"missing SQL file for {ds.dataset_id}: {path}")
            continue
        text = path.read_text(encoding="utf-8")
        if "{{ run_id }}" not in text:
            errors.append(f"{ds.sql_file} missing {{{{ run_id }}}} placeholder")
        for line in text.splitlines():
            stripped = line.strip().lower()
            if stripped.startswith("--"):
                continue
            for bad in ("drop ", "truncate ", "delete ", "alter ", "insert ", "update "):
                if stripped.startswith(bad.strip()) or f" {bad}" in f" {stripped}":
                    errors.append(f"destructive SQL in {ds.sql_file}: {line.strip()}")
    return errors
