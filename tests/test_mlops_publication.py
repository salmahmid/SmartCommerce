"""Unit tests for Amal BI/monitoring publication (no Spark, no PostgreSQL)."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mlops.bi.db import BiDatabaseConfigError, BiDriverMissingError, load_bi_settings
from mlops.bi.publish_to_postgres import (
    PublicationError,
    load_cube,
    load_next_day_forecast,
    load_predictions,
    main as publish_main,
    prepare_publication,
    publish,
)
from mlops.monitoring.publish_metrics import (
    MetricsPublicationError,
    load_metrics,
    main as metrics_main,
    publish_metrics,
)

# This module must not request the session-scoped Spark fixture from conftest.


def _write_cube(path: Path, rows: list[dict]) -> None:
    path.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "invoice_month": pa.array(
                [row["invoice_month"] for row in rows], type=pa.date32()
            ),
            "country": pa.array([row["country"] for row in rows], type=pa.string()),
            "line_category": pa.array(
                [row["line_category"] for row in rows], type=pa.string()
            ),
            "grouping_level": pa.array(
                [row["grouping_level"] for row in rows], type=pa.int64()
            ),
            "line_count": pa.array([row["line_count"] for row in rows], type=pa.int64()),
            "invoice_count": pa.array(
                [row["invoice_count"] for row in rows], type=pa.int64()
            ),
            "identified_customer_count": pa.array(
                [row["identified_customer_count"] for row in rows], type=pa.int64()
            ),
            "signed_quantity": pa.array(
                [row["signed_quantity"] for row in rows], type=pa.int64()
            ),
            "signed_line_amount": pa.array(
                [row["signed_line_amount"] for row in rows],
                type=pa.decimal128(28, 4),
            ),
            "gross_sales_amount": pa.array(
                [row["gross_sales_amount"] for row in rows],
                type=pa.decimal128(28, 4),
            ),
            "sales_invoice_count": pa.array(
                [row["sales_invoice_count"] for row in rows], type=pa.int64()
            ),
            "average_sales_invoice_amount": pa.array(
                [row["average_sales_invoice_amount"] for row in rows],
                type=pa.decimal128(29, 4),
            ),
        }
    )
    pq.write_table(table, path / "part-0.parquet")


def _valid_cube_rows() -> list[dict]:
    amount = Decimal("10.5000")
    return [
        {
            "invoice_month": date(2011, 1, 1),
            "country": "United Kingdom",
            "line_category": "sale",
            "grouping_level": 0,
            "line_count": 2,
            "invoice_count": 1,
            "identified_customer_count": 1,
            "signed_quantity": 2,
            "signed_line_amount": amount,
            "gross_sales_amount": amount,
            "sales_invoice_count": 1,
            "average_sales_invoice_amount": amount,
        },
        {
            "invoice_month": None,
            "country": None,
            "line_category": None,
            "grouping_level": 7,
            "line_count": 2,
            "invoice_count": 1,
            "identified_customer_count": 1,
            "signed_quantity": 2,
            "signed_line_amount": amount,
            "gross_sales_amount": amount,
            "sales_invoice_count": 1,
            "average_sales_invoice_amount": amount,
        },
    ]


def _write_predictions(root: Path, models: dict[str, list[dict]]) -> None:
    for model_name, rows in models.items():
        model_dir = root / model_name
        model_dir.mkdir(parents=True, exist_ok=True)
        table = pa.table(
            {
                "target_date": pa.array(
                    [row["target_date"] for row in rows], type=pa.date32()
                ),
                "actual": pa.array([row["actual"] for row in rows], type=pa.float64()),
                "prediction": pa.array(
                    [row["prediction"] for row in rows], type=pa.float64()
                ),
            }
        )
        pq.write_table(table, model_dir / "part-0.parquet")


def _aligned_models(*, baseline_null: bool = False) -> dict[str, list[dict]]:
    day = date(2011, 8, 24)
    actual = 100.0
    return {
        "seasonal_lag_7": [
            {
                "target_date": day,
                "actual": actual,
                "prediction": None if baseline_null else 90.0,
            }
        ],
        "linear_regression": [
            {"target_date": day, "actual": actual, "prediction": 95.0}
        ],
        "random_forest": [
            {"target_date": day, "actual": actual, "prediction": 97.0}
        ],
    }


def _write_metrics_json(path: Path, **overrides) -> None:
    payload = {
        "periods": {"test": {"rows": 1}},
        "selected_by_validation_mae": "random_forest",
        "validation": {},
        "test": {},
        "next_day": {"target_date": "2011-12-09", "prediction": 70285.66812508549},
    }
    payload.update(overrides)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload) + "\n", encoding="utf-8")


def _write_run(tmp_path: Path, *, baseline_null: bool = False) -> Path:
    run_dir = tmp_path / "run"
    _write_cube(run_dir / "cube", _valid_cube_rows())
    _write_predictions(
        run_dir / "ml" / "test_predictions",
        _aligned_models(baseline_null=baseline_null),
    )
    _write_metrics_json(run_dir / "ml" / "metrics.json")
    return run_dir


def test_load_valid_cube_preserves_decimal(tmp_path: Path):
    cube_dir = tmp_path / "cube"
    _write_cube(cube_dir, _valid_cube_rows())
    rows = load_cube(cube_dir)
    assert len(rows) == 2
    assert any(row["grouping_level"] == 7 for row in rows)
    assert isinstance(rows[0]["signed_line_amount"], Decimal)
    assert rows[0]["signed_line_amount"] == Decimal("10.5000")


def test_cube_rejects_missing_required_column(tmp_path: Path):
    cube_dir = tmp_path / "cube"
    cube_dir.mkdir()
    table = pa.table({"grouping_level": pa.array([7], type=pa.int64())})
    pq.write_table(table, cube_dir / "part-0.parquet")
    with pytest.raises(PublicationError, match="missing required columns"):
        load_cube(cube_dir)


def test_cube_rejects_invalid_grouping_level(tmp_path: Path):
    rows = _valid_cube_rows()
    rows[0]["grouping_level"] = 8
    _write_cube(tmp_path / "cube", rows)
    with pytest.raises(PublicationError, match="grouping_level"):
        load_cube(tmp_path / "cube")


def test_cube_rejects_duplicate_dimensional_key(tmp_path: Path):
    rows = _valid_cube_rows()
    rows.append(dict(rows[0]))
    _write_cube(tmp_path / "cube", rows)
    with pytest.raises(PublicationError, match="duplicate dimensional key"):
        load_cube(tmp_path / "cube")


def test_load_predictions_three_models(tmp_path: Path):
    root = tmp_path / "preds"
    _write_predictions(root, _aligned_models())
    rows = load_predictions(root)
    assert len(rows) == 3
    assert {row["model_name"] for row in rows} == set(_aligned_models())


def test_baseline_null_prediction_preserved(tmp_path: Path):
    root = tmp_path / "preds"
    _write_predictions(root, _aligned_models(baseline_null=True))
    rows = load_predictions(root)
    baseline = [row for row in rows if row["model_name"] == "seasonal_lag_7"][0]
    assert baseline["prediction"] is None


def test_predictions_reject_duplicate_dates(tmp_path: Path):
    models = _aligned_models()
    models["seasonal_lag_7"].append(dict(models["seasonal_lag_7"][0]))
    _write_predictions(tmp_path / "preds", models)
    with pytest.raises(PublicationError, match="duplicate target_date"):
        load_predictions(tmp_path / "preds")


def test_predictions_reject_inconsistent_actuals(tmp_path: Path):
    models = _aligned_models()
    models["random_forest"][0]["actual"] = 999.0
    _write_predictions(tmp_path / "preds", models)
    with pytest.raises(PublicationError, match="actual pairs differ"):
        load_predictions(tmp_path / "preds")


def test_load_next_day_forecast(tmp_path: Path):
    path = tmp_path / "metrics.json"
    _write_metrics_json(path)
    forecast = load_next_day_forecast(path)
    assert forecast["model_name"] == "random_forest"
    assert forecast["target_date"] == date(2011, 12, 9)
    assert forecast["prediction"] == pytest.approx(70285.66812508549)


def test_metrics_valid_and_preserve_null(tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": 10,
                "bronze_stream_rows": None,
                "silver_rows": 10,
                "quarantine_rows": 0,
                "gold_fact_rows": 10,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 1,
                "silver_cancellation_candidates": 2,
            }
        ),
        encoding="utf-8",
    )
    metrics = load_metrics(path)
    assert metrics["bronze_stream_rows"] is None
    assert metrics["generated_at"] == datetime(2026, 12, 8, 21, 26, 4, tzinfo=timezone.utc)


def test_metrics_reject_negative_count(tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": -1,
                "bronze_stream_rows": None,
                "silver_rows": 0,
                "quarantine_rows": 0,
                "gold_fact_rows": 0,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 0,
                "silver_cancellation_candidates": 0,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(MetricsPublicationError, match="non-negative"):
        load_metrics(path)


def test_metrics_reject_boolean_count(tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": True,
                "bronze_stream_rows": None,
                "silver_rows": 0,
                "quarantine_rows": 0,
                "gold_fact_rows": 0,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 0,
                "silver_cancellation_candidates": 0,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(MetricsPublicationError, match="integer or null"):
        load_metrics(path)


def test_metrics_reject_invalid_grain(tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "detail_rows",
                "bronze_batch_rows": 0,
                "bronze_stream_rows": None,
                "silver_rows": 0,
                "quarantine_rows": 0,
                "gold_fact_rows": 0,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 0,
                "silver_cancellation_candidates": 0,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(MetricsPublicationError, match="grain"):
        load_metrics(path)


def test_metrics_reject_naive_timestamp(tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": 0,
                "bronze_stream_rows": None,
                "silver_rows": 0,
                "quarantine_rows": 0,
                "gold_fact_rows": 0,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 0,
                "silver_cancellation_candidates": 0,
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(MetricsPublicationError, match="timezone"):
        load_metrics(path)


def test_dry_run_without_postgres(tmp_path: Path, capsys):
    run_dir = _write_run(tmp_path, baseline_null=True)
    code = publish_main(
        ["--run-dir", str(run_dir), "--run-id", "unit-run", "--dry-run"]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "DRY-RUN OK" in out
    assert "no PostgreSQL connection opened" in out


def test_missing_run_dir_fails(tmp_path: Path):
    with pytest.raises(PublicationError, match="Missing run directory"):
        prepare_publication(tmp_path / "absent", "unit-run")


def test_missing_metrics_file_fails_cli(tmp_path: Path):
    code = metrics_main(["--input", str(tmp_path / "absent.json"), "--dry-run"])
    assert code == 1


def test_bi_settings_require_password(monkeypatch):
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_NAME", "bi")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_USER", "amal")
    monkeypatch.delenv("SMARTCOMMERCE_BI_DB_PASSWORD", raising=False)
    with pytest.raises(BiDatabaseConfigError, match="SMARTCOMMERCE_BI_DB_PASSWORD"):
        load_bi_settings()


def test_publish_conflict_detection_with_mock(monkeypatch, tmp_path: Path):
    run_dir = _write_run(tmp_path)
    prepared = prepare_publication(run_dir, "conflict-run")

    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_NAME", "bi")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_USER", "amal")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_PASSWORD", "not-a-real-secret-for-logs")

    fake_psycopg = MagicMock()
    monkeypatch.setattr(
        "mlops.bi.publish_to_postgres.require_psycopg", lambda: fake_psycopg
    )

    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    conn.__enter__.return_value = conn
    monkeypatch.setattr(
        "mlops.bi.publish_to_postgres.connect_bi", lambda settings=None: conn
    )

    # Existing forecast differs from artefact -> conflict, transaction aborted.
    cursor.fetchall.side_effect = [[], []]
    cursor.fetchone.return_value = {
        "model_name": "linear_regression",
        "target_date": date(2011, 12, 9),
        "prediction": 1.0,
    }

    with pytest.raises(PublicationError, match="Conflict on bi.next_day_forecast"):
        publish(prepared)
    conn.close.assert_called()


def test_metrics_publish_idempotent_same_values(monkeypatch, tmp_path: Path):
    path = tmp_path / "pipeline_metrics.json"
    path.write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": 10,
                "bronze_stream_rows": None,
                "silver_rows": 10,
                "quarantine_rows": 0,
                "gold_fact_rows": 10,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 1,
                "silver_cancellation_candidates": 2,
            }
        ),
        encoding="utf-8",
    )
    metrics = load_metrics(path)

    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_NAME", "bi")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_USER", "amal")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_PASSWORD", "unit-test-only")

    fake_psycopg = MagicMock()
    monkeypatch.setattr(
        "mlops.monitoring.publish_metrics.require_psycopg", lambda: fake_psycopg
    )
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value.__enter__.return_value = cursor
    conn.__enter__.return_value = conn
    monkeypatch.setattr(
        "mlops.monitoring.publish_metrics.connect_bi", lambda settings=None: conn
    )
    cursor.fetchone.return_value = {
        "grain": "aggregate_counts_only",
        "bronze_batch_rows": 10,
        "bronze_stream_rows": None,
        "silver_rows": 10,
        "quarantine_rows": 0,
        "gold_fact_rows": 10,
        "rows_observed_on_both_paths": 0,
        "silver_rows_with_customer_id_missing": 1,
        "silver_cancellation_candidates": 2,
    }

    result = publish_metrics(metrics)
    assert result["status"] == "unchanged"
    assert cursor.execute.call_count == 1


def test_publish_requires_psycopg_when_not_dry_run(monkeypatch, tmp_path: Path):
    run_dir = _write_run(tmp_path)
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_NAME", "bi")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_USER", "amal")
    monkeypatch.setenv("SMARTCOMMERCE_BI_DB_PASSWORD", "unit-test-only")

    def _missing():
        raise BiDriverMissingError("psycopg missing")

    monkeypatch.setattr("mlops.bi.publish_to_postgres.require_psycopg", _missing)
    code = publish_main(
        ["--run-dir", str(run_dir), "--run-id", "unit-run"]
    )
    assert code == 1
