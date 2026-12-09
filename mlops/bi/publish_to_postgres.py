"""Publish Analytics cube and ML artefacts to the BI PostgreSQL schema.

Dry-run validates artefacts with PyArrow/JSON only — no network, no psycopg.
Real publication requires psycopg 3 (proposed, not installed in this session).
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Iterable, Sequence

import pyarrow as pa
import pyarrow.dataset as ds

from mlops.bi.db import (
    BiDatabaseConfigError,
    BiDriverMissingError,
    connect_bi,
    load_bi_settings,
    require_psycopg,
)

MODEL_NAMES = ("seasonal_lag_7", "linear_regression", "random_forest")

CUBE_COLUMNS = (
    "invoice_month",
    "country",
    "line_category",
    "grouping_level",
    "line_count",
    "invoice_count",
    "identified_customer_count",
    "signed_quantity",
    "signed_line_amount",
    "gross_sales_amount",
    "sales_invoice_count",
    "average_sales_invoice_amount",
)

CUBE_NON_NULL = (
    "grouping_level",
    "line_count",
    "invoice_count",
    "identified_customer_count",
    "sales_invoice_count",
)

CUBE_DECIMAL_COLUMNS = (
    "signed_line_amount",
    "gross_sales_amount",
    "average_sales_invoice_amount",
)

PRED_COLUMNS = ("target_date", "actual", "prediction")

FORBIDDEN_CUBE_COLUMNS = frozenset(
    {
        "customer_id",
        "Customer ID",
        "customerid",
        "source_row_id",
        "invoice",
    }
)


class PublicationError(ValueError):
    """Raised when artefact validation or conflict detection fails."""


def _as_date(value: Any) -> date | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value[:10])
    raise PublicationError(f"Unsupported date value: {value!r}")


def _require_columns(names: Sequence[str], required: Sequence[str], label: str) -> None:
    missing = [col for col in required if col not in names]
    if missing:
        raise PublicationError(f"{label}: missing required columns: {', '.join(missing)}")


def _read_parquet_table(path: Path) -> pa.Table:
    if not path.exists():
        raise PublicationError(f"Missing artefact path: {path}")
    return ds.dataset(str(path), format="parquet").to_table()


def load_cube(cube_dir: Path) -> list[dict[str, Any]]:
    """Load and validate the Analytics cube Parquet directory."""
    table = _read_parquet_table(cube_dir)
    names = list(table.column_names)
    forbidden = FORBIDDEN_CUBE_COLUMNS.intersection(names)
    if forbidden:
        raise PublicationError(
            "Cube contains forbidden individual identifiers/columns: "
            + ", ".join(sorted(forbidden))
        )
    _require_columns(names, CUBE_COLUMNS, "Cube")

    rows: list[dict[str, Any]] = []
    for batch in table.to_batches():
        columns = {name: batch.column(name) for name in CUBE_COLUMNS}
        for i in range(batch.num_rows):
            row = {name: columns[name][i].as_py() for name in CUBE_COLUMNS}
            for name in CUBE_NON_NULL:
                if row[name] is None:
                    raise PublicationError(f"Cube: null value in non-nullable column {name}")
            level = row["grouping_level"]
            if not isinstance(level, int) or isinstance(level, bool) or level < 0 or level > 7:
                raise PublicationError(f"Cube: invalid grouping_level {level!r}")
            for name in ("line_count", "invoice_count", "identified_customer_count", "sales_invoice_count"):
                value = row[name]
                if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                    raise PublicationError(f"Cube: invalid count {name}={value!r}")
            if row["signed_quantity"] is not None and (
                isinstance(row["signed_quantity"], bool)
                or not isinstance(row["signed_quantity"], int)
            ):
                raise PublicationError(
                    f"Cube: invalid signed_quantity {row['signed_quantity']!r}"
                )
            for name in CUBE_DECIMAL_COLUMNS:
                value = row[name]
                if value is None:
                    continue
                if isinstance(value, float):
                    raise PublicationError(
                        f"Cube: amount {name} must stay Decimal-compatible, got float"
                    )
                if not isinstance(value, Decimal):
                    row[name] = Decimal(str(value))
            row["invoice_month"] = _as_date(row["invoice_month"])
            rows.append(row)

    if not rows:
        raise PublicationError("Cube: empty dataset")

    keys = [
        (
            row["grouping_level"],
            row["invoice_month"],
            row["country"],
            row["line_category"],
        )
        for row in rows
    ]
    if len(keys) != len(set(keys)):
        raise PublicationError("Cube: duplicate dimensional key including grouping_level")

    if not any(row["grouping_level"] == 7 for row in rows):
        raise PublicationError("Cube: missing global row at grouping_level = 7")

    return rows


def load_predictions(predictions_root: Path) -> list[dict[str, Any]]:
    """Load benchmark test predictions for the three evaluated models."""
    by_model: dict[str, list[dict[str, Any]]] = {}
    for model_name in MODEL_NAMES:
        model_dir = predictions_root / model_name
        table = _read_parquet_table(model_dir)
        _require_columns(table.column_names, PRED_COLUMNS, f"Predictions/{model_name}")
        rows: list[dict[str, Any]] = []
        dates: list[date] = []
        for batch in table.to_batches():
            target_dates = batch.column("target_date")
            actuals = batch.column("actual")
            predictions = batch.column("prediction")
            for i in range(batch.num_rows):
                target = _as_date(target_dates[i].as_py())
                actual = actuals[i].as_py()
                prediction = predictions[i].as_py()
                if target is None:
                    raise PublicationError(f"{model_name}: null target_date")
                if actual is None or isinstance(actual, bool) or not isinstance(actual, (int, float)):
                    raise PublicationError(f"{model_name}: invalid actual {actual!r}")
                if prediction is not None and (
                    isinstance(prediction, bool) or not isinstance(prediction, (int, float))
                ):
                    raise PublicationError(
                        f"{model_name}: invalid prediction {prediction!r}"
                    )
                rows.append(
                    {
                        "model_name": model_name,
                        "target_date": target,
                        "actual": float(actual),
                        "prediction": None if prediction is None else float(prediction),
                    }
                )
                dates.append(target)
        if len(dates) != len(set(dates)):
            raise PublicationError(f"{model_name}: duplicate target_date values")
        if not rows:
            raise PublicationError(f"{model_name}: empty predictions")
        by_model[model_name] = rows

    reference = {
        (row["target_date"], row["actual"]) for row in by_model[MODEL_NAMES[0]]
    }
    for model_name in MODEL_NAMES[1:]:
        observed = {
            (row["target_date"], row["actual"]) for row in by_model[model_name]
        }
        if observed != reference:
            raise PublicationError(
                f"{model_name}: target_date/actual pairs differ from {MODEL_NAMES[0]}"
            )

    published: list[dict[str, Any]] = []
    for model_name in MODEL_NAMES:
        published.extend(by_model[model_name])
    return published


def load_next_day_forecast(metrics_path: Path) -> dict[str, Any]:
    """Read analytics_ml.forecast metrics.json and extract the final next-day forecast."""
    if not metrics_path.is_file():
        raise PublicationError(f"Missing ML metrics JSON: {metrics_path}")
    payload = json.loads(metrics_path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise PublicationError("ML metrics JSON must be an object")

    selected = payload.get("selected_by_validation_mae")
    next_day = payload.get("next_day")
    if not isinstance(selected, str) or not selected:
        raise PublicationError("ML metrics: selected_by_validation_mae missing or invalid")
    if not isinstance(next_day, dict):
        raise PublicationError("ML metrics: next_day missing or invalid")

    target_raw = next_day.get("target_date")
    prediction = next_day.get("prediction")
    target = _as_date(target_raw)
    if target is None:
        raise PublicationError("ML metrics: next_day.target_date missing")
    if prediction is None or isinstance(prediction, bool) or not isinstance(prediction, (int, float)):
        raise PublicationError(f"ML metrics: invalid next_day.prediction {prediction!r}")

    return {
        "model_name": selected,
        "target_date": target,
        "prediction": float(prediction),
    }


def prepare_publication(run_dir: Path, run_id: str) -> dict[str, Any]:
    """Validate artefacts and return in-memory payloads ready for publication."""
    if not run_id or not str(run_id).strip():
        raise PublicationError("run_id is required")
    run_id = str(run_id).strip()
    if not run_dir.exists():
        raise PublicationError(f"Missing run directory: {run_dir}")

    cube_rows = load_cube(run_dir / "cube")
    prediction_rows = load_predictions(run_dir / "ml" / "test_predictions")
    forecast = load_next_day_forecast(run_dir / "ml" / "metrics.json")

    cube_payload = [{"run_id": run_id, **row} for row in cube_rows]
    pred_payload = [{"run_id": run_id, **row} for row in prediction_rows]
    forecast_payload = {"run_id": run_id, **forecast}

    levels = Counter(row["grouping_level"] for row in cube_rows)
    per_model = Counter(row["model_name"] for row in prediction_rows)

    return {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "cube_rows": cube_payload,
        "prediction_rows": pred_payload,
        "forecast": forecast_payload,
        "cube_row_count": len(cube_payload),
        "prediction_row_count": len(pred_payload),
        "grouping_levels": dict(sorted(levels.items())),
        "predictions_per_model": dict(per_model),
    }


def _rows_conflict(existing: dict[str, Any], candidate: dict[str, Any], fields: Iterable[str]) -> bool:
    for field in fields:
        left = existing.get(field)
        right = candidate.get(field)
        if isinstance(left, Decimal) or isinstance(right, Decimal):
            if left is None or right is None:
                if left != right:
                    return True
                continue
            if Decimal(str(left)) != Decimal(str(right)):
                return True
            continue
        if left != right:
            return True
    return False


def _publish_cube(cursor, rows: Sequence[dict[str, Any]], run_id: str) -> int:
    cursor.execute(
        """
        SELECT invoice_month, country, line_category, grouping_level,
               line_count, invoice_count, identified_customer_count,
               signed_quantity, signed_line_amount, gross_sales_amount,
               sales_invoice_count, average_sales_invoice_amount
        FROM bi.sales_cube
        WHERE run_id = %s
        """,
        (run_id,),
    )
    existing = {
        (
            row["grouping_level"],
            row["invoice_month"],
            row["country"],
            row["line_category"],
        ): dict(row)
        for row in cursor.fetchall()
    }
    inserted = 0
    compare_fields = (
        "line_count",
        "invoice_count",
        "identified_customer_count",
        "signed_quantity",
        "signed_line_amount",
        "gross_sales_amount",
        "sales_invoice_count",
        "average_sales_invoice_amount",
    )
    for row in rows:
        key = (
            row["grouping_level"],
            row["invoice_month"],
            row["country"],
            row["line_category"],
        )
        if key in existing:
            if _rows_conflict(existing[key], row, compare_fields):
                raise PublicationError(
                    f"Conflict on bi.sales_cube for run_id={run_id!r} key={key!r}: "
                    "existing values differ from the artefact"
                )
            continue
        cursor.execute(
            """
            INSERT INTO bi.sales_cube (
                run_id, invoice_month, country, line_category, grouping_level,
                line_count, invoice_count, identified_customer_count,
                signed_quantity, signed_line_amount, gross_sales_amount,
                sales_invoice_count, average_sales_invoice_amount
            ) VALUES (
                %s, %s, %s, %s, %s,
                %s, %s, %s,
                %s, %s, %s,
                %s, %s
            )
            """,
            (
                row["run_id"],
                row["invoice_month"],
                row["country"],
                row["line_category"],
                row["grouping_level"],
                row["line_count"],
                row["invoice_count"],
                row["identified_customer_count"],
                row["signed_quantity"],
                row["signed_line_amount"],
                row["gross_sales_amount"],
                row["sales_invoice_count"],
                row["average_sales_invoice_amount"],
            ),
        )
        inserted += 1
    return inserted


def _publish_predictions(cursor, rows: Sequence[dict[str, Any]], run_id: str) -> int:
    cursor.execute(
        """
        SELECT model_name, target_date, actual, prediction
        FROM bi.ml_predictions
        WHERE run_id = %s
        """,
        (run_id,),
    )
    existing = {
        (row["model_name"], row["target_date"]): dict(row) for row in cursor.fetchall()
    }
    inserted = 0
    for row in rows:
        key = (row["model_name"], row["target_date"])
        if key in existing:
            if _rows_conflict(existing[key], row, ("actual", "prediction")):
                raise PublicationError(
                    f"Conflict on bi.ml_predictions for run_id={run_id!r} key={key!r}"
                )
            continue
        cursor.execute(
            """
            INSERT INTO bi.ml_predictions (
                run_id, model_name, target_date, actual, prediction
            ) VALUES (%s, %s, %s, %s, %s)
            """,
            (
                row["run_id"],
                row["model_name"],
                row["target_date"],
                row["actual"],
                row["prediction"],
            ),
        )
        inserted += 1
    return inserted


def _publish_forecast(cursor, forecast: dict[str, Any]) -> int:
    run_id = forecast["run_id"]
    cursor.execute(
        """
        SELECT model_name, target_date, prediction
        FROM bi.next_day_forecast
        WHERE run_id = %s
        """,
        (run_id,),
    )
    existing = cursor.fetchone()
    if existing is not None:
        existing_row = dict(existing)
        if _rows_conflict(existing_row, forecast, ("model_name", "target_date", "prediction")):
            raise PublicationError(
                f"Conflict on bi.next_day_forecast for run_id={run_id!r}: "
                "existing forecast differs from the artefact"
            )
        return 0
    cursor.execute(
        """
        INSERT INTO bi.next_day_forecast (
            run_id, model_name, target_date, prediction
        ) VALUES (%s, %s, %s, %s)
        """,
        (
            forecast["run_id"],
            forecast["model_name"],
            forecast["target_date"],
            forecast["prediction"],
        ),
    )
    return 1


def publish(prepared: dict[str, Any]) -> dict[str, Any]:
    """Publish a prepared payload transactionally to PostgreSQL."""
    settings = load_bi_settings()
    psycopg = require_psycopg()
    dict_row = psycopg.rows.dict_row

    conn = connect_bi(settings)
    conn.row_factory = dict_row
    try:
        with conn:
            with conn.cursor() as cursor:
                cube_inserted = _publish_cube(
                    cursor, prepared["cube_rows"], prepared["run_id"]
                )
                pred_inserted = _publish_predictions(
                    cursor, prepared["prediction_rows"], prepared["run_id"]
                )
                forecast_inserted = _publish_forecast(cursor, prepared["forecast"])
        return {
            "status": "published",
            "run_id": prepared["run_id"],
            "cube_inserted": cube_inserted,
            "predictions_inserted": pred_inserted,
            "forecast_inserted": forecast_inserted,
            "connection": settings.redacted(),
        }
    finally:
        conn.close()


def format_dry_run_report(prepared: dict[str, Any]) -> str:
    forecast = prepared["forecast"]
    lines = [
        "DRY-RUN OK — no PostgreSQL connection opened",
        f"run_id={prepared['run_id']}",
        f"run_dir={prepared['run_dir']}",
        f"cube_rows_ready={prepared['cube_row_count']}",
        f"cube_grouping_levels={prepared['grouping_levels']}",
        f"prediction_rows_ready={prepared['prediction_row_count']}",
        f"predictions_per_model={prepared['predictions_per_model']}",
        (
            "next_day_forecast="
            f"model={forecast['model_name']} "
            f"target_date={forecast['target_date'].isoformat()} "
            f"prediction={forecast['prediction']}"
        ),
        "note=next_day target_date is historical (Online Retail II), not calendar today",
        "driver=psycopg not required for dry-run",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate artefacts without connecting to PostgreSQL",
    )
    args = parser.parse_args(argv)

    try:
        prepared = prepare_publication(args.run_dir, args.run_id)
        if args.dry_run:
            print(format_dry_run_report(prepared))
            return 0
        result = publish(prepared)
        # Never print secrets; connection metadata is already redacted.
        print(json.dumps(result, default=str, indent=2))
        return 0
    except (PublicationError, BiDatabaseConfigError, BiDriverMissingError, FileNotFoundError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
