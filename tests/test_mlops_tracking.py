"""Unit tests for Amal MLflow tracking preparation (no Spark, no MLflow server)."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from mlops.mlflow.track_experiment import (
    MLflowMissingError,
    TrackingConfigError,
    TrackingConflictError,
    load_tracking_uri,
    main as track_main,
    publish_manifest,
    require_external_mlflow,
)
from mlops.mlflow.tracking_manifest import (
    TrackingManifestError,
    build_tracking_manifest,
    load_metrics_json,
)

# Do not request the session-scoped Spark fixture.


def _metrics_payload(**overrides):
    payload = {
        "periods": {
            "train": {"rows": 497, "first_date": "2009-12-29", "last_date": "2011-05-09"},
            "validation": {
                "rows": 106,
                "first_date": "2011-05-10",
                "last_date": "2011-08-23",
            },
            "test": {"rows": 107, "first_date": "2011-08-24", "last_date": "2011-12-08"},
        },
        "selected_by_validation_mae": "random_forest",
        "validation": {
            "seasonal_lag_7": {
                "MAE": 10017.39,
                "RMSE": 13886.52,
                "R2": 0.30,
                "WAPE": 0.39,
            },
            "linear_regression": {
                "MAE": 9034.25,
                "RMSE": 11659.96,
                "R2": 0.51,
                "WAPE": 0.35,
            },
            "random_forest": {
                "MAE": 8403.90,
                "RMSE": 11649.01,
                "R2": 0.51,
                "WAPE": 0.33,
            },
        },
        "test": {
            "seasonal_lag_7": {
                "MAE": 13663.03,
                "RMSE": 19480.36,
                "R2": 0.40,
                "WAPE": 0.3378283,
            },
            "linear_regression": {
                "MAE": 12545.29,
                "RMSE": 16490.33,
                "R2": 0.57,
                "WAPE": 0.3101913,
            },
            "random_forest": {
                "MAE": 10710.54,
                "RMSE": 15951.66,
                "R2": 0.60,
                "WAPE": 0.26482579,
            },
        },
        "next_day": {"target_date": "2011-12-09", "prediction": 70285.66812508549},
    }
    payload.update(overrides)
    return payload


def _write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload) + "\n", encoding="utf-8")


def _touch_predictions(run_dir: Path) -> None:
    for model in ("seasonal_lag_7", "linear_regression", "random_forest"):
        model_dir = run_dir / "ml" / "test_predictions" / model
        model_dir.mkdir(parents=True, exist_ok=True)
        (model_dir / "part-0.parquet").write_bytes(b"PAR1")


def _write_spark_metadata(run_dir: Path) -> None:
    meta_dir = run_dir / "ml" / "forecast_model" / "metadata"
    data_dir = run_dir / "ml" / "forecast_model" / "data"
    meta_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)
    (data_dir / "_SUCCESS").write_text("", encoding="utf-8")
    meta = {
        "class": "org.apache.spark.ml.regression.RandomForestRegressionModel",
        "sparkVersion": "4.1.0",
        "paramMap": {
            "labelCol": "actual",
            "maxDepth": 5,
            "numTrees": 30,
            "seed": 42,
        },
        "numFeatures": 10,
        "numTrees": 30,
    }
    (meta_dir / "part-00000.txt").write_text(json.dumps(meta), encoding="utf-8")


def _write_run(tmp_path: Path, payload: dict | None = None) -> Path:
    run_dir = tmp_path / "run"
    _write_json(run_dir / "ml" / "metrics.json", payload or _metrics_payload())
    _touch_predictions(run_dir)
    _write_spark_metadata(run_dir)
    return run_dir


def test_load_valid_metrics_json(tmp_path: Path):
    path = tmp_path / "metrics.json"
    _write_json(path, _metrics_payload())
    data = load_metrics_json(path)
    assert data["selected_by_validation_mae"] == "random_forest"


def test_reject_invalid_json(tmp_path: Path):
    path = tmp_path / "metrics.json"
    path.write_text("{not-json", encoding="utf-8")
    with pytest.raises(TrackingManifestError, match="Invalid metrics JSON"):
        load_metrics_json(path)


def test_reject_missing_required_key(tmp_path: Path):
    payload = _metrics_payload()
    del payload["next_day"]
    path = tmp_path / "metrics.json"
    _write_json(path, payload)
    with pytest.raises(TrackingManifestError, match="missing required keys"):
        load_metrics_json(path)


def test_reject_non_finite_metric(tmp_path: Path):
    payload = _metrics_payload()
    payload["validation"]["random_forest"]["MAE"] = float("nan")
    run_dir = _write_run(tmp_path, payload)
    with pytest.raises(TrackingManifestError, match="finite"):
        build_tracking_manifest(run_dir, "unit-run")


def test_reject_boolean_metric(tmp_path: Path):
    payload = _metrics_payload()
    payload["test"]["random_forest"]["MAE"] = True
    run_dir = _write_run(tmp_path, payload)
    with pytest.raises(TrackingManifestError, match="finite number"):
        build_tracking_manifest(run_dir, "unit-run")


def test_validate_expected_models_and_selection(tmp_path: Path):
    run_dir = _write_run(tmp_path)
    manifest = build_tracking_manifest(run_dir, "unit-run")
    assert manifest.selected_model == "random_forest"
    assert {run.model_name for run in manifest.logical_runs[:3]} == {
        "seasonal_lag_7",
        "linear_regression",
        "random_forest",
    }


def test_selection_mismatch_rejected(tmp_path: Path):
    payload = _metrics_payload()
    payload["selected_by_validation_mae"] = "linear_regression"
    run_dir = _write_run(tmp_path, payload)
    with pytest.raises(TrackingManifestError, match="does not match"):
        build_tracking_manifest(run_dir, "unit-run")


def test_prepare_three_benchmark_runs(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    benchmarks = [run for run in manifest.logical_runs if run.model_stage == "benchmark"]
    assert len(benchmarks) == 3
    assert {run.logical_name for run in benchmarks} == {
        "benchmark-seasonal-lag-7",
        "benchmark-linear-regression",
        "benchmark-random-forest",
    }


def test_prepare_final_run_separated(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    finals = [run for run in manifest.logical_runs if run.model_stage == "final_retrained"]
    assert len(finals) == 1
    assert finals[0].logical_name == "final-retrained-model"
    assert finals[0].params["retrain_rows"] == "710"


def test_final_run_has_no_benchmark_metrics(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    final = [run for run in manifest.logical_runs if run.model_stage == "final_retrained"][0]
    forbidden = {
        "validation_mae",
        "validation_rmse",
        "validation_r2",
        "validation_wape",
        "test_mae",
        "test_rmse",
        "test_r2",
        "test_wape",
    }
    assert forbidden.isdisjoint(final.metrics)
    assert "next_day_prediction_gbp" in final.metrics


def test_wape_preserved_as_ratio(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    rf = [run for run in manifest.logical_runs if run.logical_name == "benchmark-random-forest"][0]
    assert rf.metrics["test_wape"] == pytest.approx(0.26482579)
    assert rf.metrics["test_wape"] < 1
    assert rf.tags["wape_unit"] == "ratio"


def test_historical_forecast_date_preserved(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    final = [run for run in manifest.logical_runs if run.model_stage == "final_retrained"][0]
    assert final.params["next_day_target_date"] == "2011-12-09"
    assert "historical" in final.params["next_day_note"]


def test_missing_prediction_artefact(tmp_path: Path):
    run_dir = _write_run(tmp_path)
    target = run_dir / "ml" / "test_predictions" / "linear_regression"
    for path in target.iterdir():
        path.unlink()
    target.rmdir()
    with pytest.raises(TrackingManifestError, match="Missing prediction artefact"):
        build_tracking_manifest(run_dir, "unit-run")


def test_missing_final_model_artefact(tmp_path: Path):
    run_dir = tmp_path / "run"
    _write_json(run_dir / "ml" / "metrics.json", _metrics_payload())
    _touch_predictions(run_dir)
    with pytest.raises(TrackingManifestError, match="Missing final Spark model"):
        build_tracking_manifest(run_dir, "unit-run")


def test_artefact_association(tmp_path: Path):
    run_dir = _write_run(tmp_path)
    manifest = build_tracking_manifest(run_dir, "unit-run")
    rf = [run for run in manifest.logical_runs if run.logical_name == "benchmark-random-forest"][0]
    assert any("random_forest" in path for path in rf.artifact_dirs)
    assert any(path.endswith("metrics.json") for path in rf.artifact_files)
    final = [run for run in manifest.logical_runs if run.model_stage == "final_retrained"][0]
    assert any("forecast_model" in path for path in final.artifact_dirs)


def test_dry_run_without_mlflow_package(tmp_path: Path, capsys, monkeypatch):
    monkeypatch.setattr(
        "mlops.mlflow.track_experiment.require_external_mlflow",
        lambda: (_ for _ in ()).throw(MLflowMissingError("absent")),
    )
    run_dir = _write_run(tmp_path)
    code = track_main(
        [
            "--run-dir",
            str(run_dir),
            "--run-id",
            "unit-run",
            "--experiment-name",
            "smartcommerce-sales-forecast",
            "--dry-run",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "DRY-RUN OK — 4 logical runs prepared; no MLflow connection opened" in out
    assert "mlruns_directory=not_created" in out


def test_dry_run_no_backend_side_effects(tmp_path: Path, monkeypatch):
    run_dir = _write_run(tmp_path)
    monkeypatch.chdir(tmp_path)
    code = track_main(
        [
            "--run-dir",
            str(run_dir),
            "--run-id",
            "unit-run",
            "--dry-run",
        ]
    )
    assert code == 0
    assert not (tmp_path / "mlruns").exists()


def test_reject_empty_run_id(tmp_path: Path):
    with pytest.raises(TrackingManifestError, match="pipeline_run_id"):
        build_tracking_manifest(_write_run(tmp_path), "  ")


def test_real_mode_missing_tracking_uri(monkeypatch):
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    with pytest.raises(TrackingConfigError, match="MLFLOW_TRACKING_URI"):
        load_tracking_uri()


def test_real_mode_fails_without_mlflow(tmp_path: Path, monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")
    monkeypatch.setattr(
        "mlops.mlflow.track_experiment.require_external_mlflow",
        lambda: (_ for _ in ()).throw(MLflowMissingError("absent")),
    )
    code = track_main(
        ["--run-dir", str(_write_run(tmp_path)), "--run-id", "unit-run"]
    )
    assert code == 1


def test_require_external_mlflow_absent():
    # Current environment has no top-level mlflow package.
    with pytest.raises(MLflowMissingError):
        require_external_mlflow()


def test_publish_idempotent_and_conflict(monkeypatch, tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")

    fake_mlflow = MagicMock()
    experiment = MagicMock()
    experiment.experiment_id = "exp-1"
    fake_mlflow.set_experiment.return_value = experiment
    client = MagicMock()
    fake_mlflow.tracking.MlflowClient.return_value = client

    finished = MagicMock()
    finished.info.status = "FINISHED"
    finished.info.run_id = "run-abc"
    finished.data.tags = {"manifest_fingerprint": manifest.fingerprint}
    finished.data.metrics = dict(manifest.logical_runs[0].metrics)

    # First logical run identical -> unchanged; force conflict on second call.
    client.search_runs.side_effect = [
        [finished],
        [
            MagicMock(
                info=MagicMock(status="FINISHED", run_id="run-old"),
                data=MagicMock(
                    tags={"manifest_fingerprint": "other"},
                    metrics={"validation_mae": 1.0},
                ),
            )
        ],
    ]
    monkeypatch.setattr(
        "mlops.mlflow.track_experiment.require_external_mlflow", lambda: fake_mlflow
    )

    with pytest.raises(TrackingConflictError, match="incompatible"):
        publish_manifest(manifest)


def test_features_match_code(tmp_path: Path):
    manifest = build_tracking_manifest(_write_run(tmp_path), "unit-run")
    assert list(manifest.features) == [
        "lag_1",
        "lag_7",
        "lag_14",
        "lag_28",
        "prior_mean_7",
        "prior_mean_28",
        "day_of_week",
        "day_of_month",
        "month",
        "is_weekend",
    ]
    final = [run for run in manifest.logical_runs if run.model_stage == "final_retrained"][0]
    assert final.params["rf_numTrees"] == "30"
    assert final.params["rf_maxDepth"] == "5"
    assert final.params["rf_seed"] == "42"
