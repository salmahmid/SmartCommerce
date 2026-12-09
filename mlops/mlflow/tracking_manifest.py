"""Validate Soumia ML artefacts and prepare logical MLflow runs (no network)."""

from __future__ import annotations

import hashlib
import json
import math
import subprocess
from dataclasses import asdict, dataclass, field
from datetime import date
from pathlib import Path
from typing import Any

# Features declared in analytics_ml.forecast.FEATURES (source: code).
CODE_FEATURES = (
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
)

BENCHMARK_MODELS = (
    "seasonal_lag_7",
    "linear_regression",
    "random_forest",
)

METRIC_KEYS = ("MAE", "RMSE", "R2", "WAPE")

# Units for documentation / tags (not converted).
METRIC_UNITS = {
    "MAE": "GBP",
    "RMSE": "GBP",
    "R2": "unitless",
    "WAPE": "ratio",
}

# Hyperparameters verified in analytics_ml.forecast.py (source: code).
RF_CODE_PARAMS = {
    "labelCol": "actual",
    "numTrees": 30,
    "maxDepth": 5,
    "seed": 42,
}
LR_CODE_PARAMS = {
    "labelCol": "actual",
}

REQUIRED_METRICS_TOP_KEYS = (
    "periods",
    "selected_by_validation_mae",
    "validation",
    "test",
    "next_day",
)


class TrackingManifestError(ValueError):
    """Raised when ML artefacts or metrics cannot be prepared for tracking."""


@dataclass(frozen=True)
class LogicalRun:
    """One logical MLflow run prepared from validated artefacts."""

    logical_name: str
    model_name: str
    model_stage: str
    params: dict[str, str]
    metrics: dict[str, float]
    tags: dict[str, str]
    artifact_dirs: tuple[str, ...] = ()
    artifact_files: tuple[str, ...] = ()
    notes: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class TrackingManifest:
    experiment_name: str
    pipeline_run_id: str
    run_dir: str
    selected_model: str
    selection_metric: str
    features: tuple[str, ...]
    periods: dict[str, Any]
    fingerprint: str
    logical_runs: tuple[LogicalRun, ...]
    observed_metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        return payload


def _require_mapping(value: Any, label: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise TrackingManifestError(f"{label} must be an object")
    return value


def _finite_number(value: Any, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TrackingManifestError(
            f"{label} must be a finite number, got {type(value).__name__}: {value!r}"
        )
    number = float(value)
    if not math.isfinite(number):
        raise TrackingManifestError(f"{label} must be finite, got {number!r}")
    return number


def _optional_finite_number(value: Any, label: str) -> float | None:
    if value is None:
        return None
    return _finite_number(value, label)


def _parse_date(value: Any, label: str) -> date:
    if not isinstance(value, str) or not value.strip():
        raise TrackingManifestError(f"{label} must be an ISO date string")
    try:
        return date.fromisoformat(value.strip()[:10])
    except ValueError as exc:
        raise TrackingManifestError(f"{label} is not a valid date: {value!r}") from exc


def _validate_period(block: Any, name: str) -> dict[str, Any]:
    data = _require_mapping(block, f"periods.{name}")
    for key in ("rows", "first_date", "last_date"):
        if key not in data:
            raise TrackingManifestError(f"periods.{name} missing key {key}")
    rows = data["rows"]
    if isinstance(rows, bool) or not isinstance(rows, int) or rows < 0:
        raise TrackingManifestError(f"periods.{name}.rows invalid: {rows!r}")
    first = _parse_date(data["first_date"], f"periods.{name}.first_date")
    last = _parse_date(data["last_date"], f"periods.{name}.last_date")
    if last < first:
        raise TrackingManifestError(f"periods.{name}: last_date before first_date")
    return {
        "rows": rows,
        "first_date": first.isoformat(),
        "last_date": last.isoformat(),
    }


def _validate_metric_block(block: Any, label: str) -> dict[str, float | None]:
    data = _require_mapping(block, label)
    missing = [key for key in METRIC_KEYS if key not in data]
    if missing:
        raise TrackingManifestError(f"{label} missing metrics: {', '.join(missing)}")
    out: dict[str, float | None] = {}
    for key in METRIC_KEYS:
        # Contract allows null R2/WAPE when denominators are zero; preserve null.
        out[key] = _optional_finite_number(data[key], f"{label}.{key}")
    return out


def load_metrics_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise TrackingManifestError(f"Missing metrics JSON: {path}")
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise TrackingManifestError(f"Invalid metrics JSON: {exc}") from exc
    data = _require_mapping(payload, "metrics.json")
    missing = [key for key in REQUIRED_METRICS_TOP_KEYS if key not in data]
    if missing:
        raise TrackingManifestError(
            "metrics.json missing required keys: " + ", ".join(missing)
        )
    return data


def read_spark_ml_metadata(model_dir: Path) -> dict[str, Any]:
    """Read native Spark MLlib metadata text without starting Spark/Java."""
    metadata_dir = model_dir / "metadata"
    if not metadata_dir.is_dir():
        raise TrackingManifestError(f"Missing Spark model metadata directory: {metadata_dir}")
    parts = sorted(metadata_dir.glob("part-*.txt"))
    if not parts:
        raise TrackingManifestError(f"No Spark metadata part file under {metadata_dir}")
    raw = parts[0].read_text(encoding="utf-8")
    try:
        meta = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise TrackingManifestError(f"Invalid Spark metadata JSON: {exc}") from exc
    if not isinstance(meta, dict):
        raise TrackingManifestError("Spark metadata must be a JSON object")
    return meta


def _prediction_dir(run_dir: Path, model_name: str) -> Path:
    return run_dir / "ml" / "test_predictions" / model_name


def _require_prediction_artefact(run_dir: Path, model_name: str) -> Path:
    path = _prediction_dir(run_dir, model_name)
    if not path.is_dir():
        raise TrackingManifestError(f"Missing prediction artefact directory: {path}")
    parquet_files = list(path.glob("*.parquet"))
    if not parquet_files:
        raise TrackingManifestError(f"No parquet predictions in {path}")
    return path


def _require_final_model(run_dir: Path) -> Path:
    path = run_dir / "ml" / "forecast_model"
    if not path.is_dir():
        raise TrackingManifestError(f"Missing final Spark model directory: {path}")
    if not (path / "metadata").is_dir() or not (path / "data").is_dir():
        raise TrackingManifestError(
            f"Incomplete Spark MLlib model directory: {path} "
            "(expected metadata/ and data/)"
        )
    return path


def _git_commit() -> str | None:
    try:
        result = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            check=False,
            capture_output=True,
            text=True,
            cwd=str(Path(__file__).resolve().parents[2]),
        )
    except OSError:
        return None
    if result.returncode != 0:
        return None
    commit = result.stdout.strip()
    return commit or None


def _flatten_metrics(prefix: str, block: dict[str, float | None]) -> dict[str, float]:
    """Map MAE/RMSE/R2/WAPE to validation_* / test_* names; skip nulls."""
    mapping = {
        "MAE": f"{prefix}_mae",
        "RMSE": f"{prefix}_rmse",
        "R2": f"{prefix}_r2",
        "WAPE": f"{prefix}_wape",
    }
    out: dict[str, float] = {}
    for key, dest in mapping.items():
        value = block[key]
        if value is None:
            continue
        out[dest] = value
    return out


def _common_tags(
    *,
    pipeline_run_id: str,
    model_name: str,
    model_stage: str,
    fingerprint: str,
    spark_version: str | None,
    delta_version: str | None,
    git_commit: str | None,
) -> dict[str, str]:
    tags = {
        "project": "SmartCommerce",
        "dataset": "Online Retail II",
        "dataset_source": "UCI Online Retail II (Chen, 2012)",
        "pipeline_run_id": pipeline_run_id,
        "model_name": model_name,
        "model_stage": model_stage,
        "selection_metric": "validation_mae",
        "feature_count": str(len(CODE_FEATURES)),
        "business_rules_status": "PROPOSED",
        "manifest_fingerprint": fingerprint,
        "wape_unit": "ratio",
        "mae_rmse_unit": "GBP",
    }
    if git_commit:
        tags["git_commit"] = git_commit
    if spark_version:
        tags["spark_version"] = spark_version
        tags["spark_version_source"] = "spark_ml_metadata"
    if delta_version:
        tags["delta_version"] = delta_version
        tags["delta_version_source"] = "project_requirements_pin"
    return tags


def _canonical_fingerprint(payload: dict[str, Any]) -> str:
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def build_tracking_manifest(
    run_dir: Path,
    pipeline_run_id: str,
    experiment_name: str = "smartcommerce-sales-forecast",
) -> TrackingManifest:
    """Validate artefacts and build four logical runs for dry-run or publish."""
    if not pipeline_run_id or not str(pipeline_run_id).strip():
        raise TrackingManifestError("run-id / pipeline_run_id is required")
    pipeline_run_id = str(pipeline_run_id).strip()
    if not experiment_name or not str(experiment_name).strip():
        raise TrackingManifestError("experiment-name is required")
    experiment_name = str(experiment_name).strip()

    if not run_dir.exists():
        raise TrackingManifestError(f"Missing run directory: {run_dir}")

    metrics_path = run_dir / "ml" / "metrics.json"
    raw = load_metrics_json(metrics_path)

    periods = {
        name: _validate_period(raw["periods"].get(name), name)
        for name in ("train", "validation", "test")
    }
    selected = raw["selected_by_validation_mae"]
    if not isinstance(selected, str) or selected not in BENCHMARK_MODELS:
        raise TrackingManifestError(
            f"selected_by_validation_mae must be one of {BENCHMARK_MODELS}, got {selected!r}"
        )

    validation = {
        name: _validate_metric_block(raw["validation"].get(name), f"validation.{name}")
        for name in BENCHMARK_MODELS
    }
    test = {
        name: _validate_metric_block(raw["test"].get(name), f"test.{name}")
        for name in BENCHMARK_MODELS
    }

    # Selection must match min validation MAE (source: analytics_ml.forecast).
    ranked = sorted(
        BENCHMARK_MODELS,
        key=lambda name: (
            validation[name]["MAE"] is None,
            validation[name]["MAE"] if validation[name]["MAE"] is not None else math.inf,
            name,
        ),
    )
    if ranked[0] != selected:
        raise TrackingManifestError(
            f"selected_by_validation_mae={selected!r} does not match "
            f"minimum validation MAE model={ranked[0]!r}"
        )

    next_day = _require_mapping(raw["next_day"], "next_day")
    target_date = _parse_date(next_day.get("target_date"), "next_day.target_date")
    prediction = _finite_number(next_day.get("prediction"), "next_day.prediction")

    for model_name in BENCHMARK_MODELS:
        _require_prediction_artefact(run_dir, model_name)

    final_model_dir: Path | None = None
    spark_meta: dict[str, Any] = {}
    if selected == "seasonal_lag_7":
        # Baseline has no trained Spark artefact by design.
        notes_final_model = (
            "selected baseline seasonal_lag_7 has no Spark MLlib model directory",
        )
    else:
        final_model_dir = _require_final_model(run_dir)
        spark_meta = read_spark_ml_metadata(final_model_dir)
        notes_final_model = (
            "native Spark MLlib directory attached as artefact path; "
            "not logged via mlflow.spark.log_model in this step",
        )

    spark_version = None
    if isinstance(spark_meta.get("sparkVersion"), str):
        spark_version = spark_meta["sparkVersion"]

    # Project pin from data_engineering/requirements-spark.txt (not runtime-imported here).
    delta_version = "4.4.1"
    git_commit = _git_commit()
    retrain_rows = periods["train"]["rows"] + periods["validation"]["rows"] + periods["test"]["rows"]

    fingerprint_payload = {
        "pipeline_run_id": pipeline_run_id,
        "experiment_name": experiment_name,
        "selected": selected,
        "periods": periods,
        "validation": validation,
        "test": test,
        "next_day": {"target_date": target_date.isoformat(), "prediction": prediction},
        "features": list(CODE_FEATURES),
        "spark_meta_paramMap": spark_meta.get("paramMap"),
        "spark_meta_class": spark_meta.get("class"),
    }
    fingerprint = _canonical_fingerprint(fingerprint_payload)

    logical_runs: list[LogicalRun] = []
    name_map = {
        "seasonal_lag_7": "benchmark-seasonal-lag-7",
        "linear_regression": "benchmark-linear-regression",
        "random_forest": "benchmark-random-forest",
    }

    for model_name in BENCHMARK_MODELS:
        params: dict[str, str] = {
            "model_name": model_name,
            "model_stage": "benchmark",
            "selection_metric": "validation_mae",
            "feature_count": str(len(CODE_FEATURES)),
            "features": ",".join(CODE_FEATURES),
            "train_rows": str(periods["train"]["rows"]),
            "validation_rows": str(periods["validation"]["rows"]),
            "test_rows": str(periods["test"]["rows"]),
            "train_first_date": periods["train"]["first_date"],
            "train_last_date": periods["train"]["last_date"],
            "validation_first_date": periods["validation"]["first_date"],
            "validation_last_date": periods["validation"]["last_date"],
            "test_first_date": periods["test"]["first_date"],
            "test_last_date": periods["test"]["last_date"],
            "param_source": "code_and_metrics_json",
        }
        notes = [
            "benchmark metrics from ml/metrics.json",
            "WAPE stored as ratio (not percent)",
            "MAE/RMSE in GBP",
        ]
        if model_name == "random_forest":
            for key, value in RF_CODE_PARAMS.items():
                params[f"rf_{key}"] = str(value)
            params["rf_param_source"] = "analytics_ml.forecast.RandomForestRegressor"
            notes.append("RF hyperparameters from code; confirmed in Spark metadata when final")
        elif model_name == "linear_regression":
            for key, value in LR_CODE_PARAMS.items():
                params[f"lr_{key}"] = str(value)
            params["lr_param_source"] = "analytics_ml.forecast.LinearRegression"
            notes.append("only labelCol verified in code; other LR defaults not asserted here")
        else:
            params["baseline_rule"] = "prediction = lag_7"
            params["baseline_param_source"] = "analytics_ml.forecast"
            notes.append("seasonal_lag_7 is not a trained Spark model; no model artefact")

        metrics = {}
        metrics.update(_flatten_metrics("validation", validation[model_name]))
        metrics.update(_flatten_metrics("test", test[model_name]))

        pred_path = _prediction_dir(run_dir, model_name)
        logical_runs.append(
            LogicalRun(
                logical_name=name_map[model_name],
                model_name=model_name,
                model_stage="benchmark",
                params=params,
                metrics=metrics,
                tags=_common_tags(
                    pipeline_run_id=pipeline_run_id,
                    model_name=model_name,
                    model_stage="benchmark",
                    fingerprint=fingerprint,
                    spark_version=spark_version,
                    delta_version=delta_version,
                    git_commit=git_commit,
                ),
                artifact_dirs=(str(pred_path.resolve()),),
                artifact_files=(str(metrics_path.resolve()),),
                notes=tuple(notes),
            )
        )

    final_params: dict[str, str] = {
        "model_name": selected,
        "model_stage": "final_retrained",
        "selection_metric": "validation_mae",
        "selection_method": "min_validation_MAE among seasonal_lag_7,linear_regression,random_forest",
        "feature_count": str(len(CODE_FEATURES)),
        "features": ",".join(CODE_FEATURES),
        "retrain_scope": "fit on all eligible feature rows (train+validation+test)",
        "retrain_rows": str(retrain_rows),
        "retrain_rows_source": "sum of periods.train/validation/test.rows from metrics.json",
        "next_day_target_date": target_date.isoformat(),
        "next_day_prediction": str(prediction),
        "next_day_note": "historical Online Retail II date, not calendar today",
        "param_source": "code_metrics_json_spark_metadata",
    }
    final_notes = list(notes_final_model) + [
        "final run does not reuse benchmark MAE/RMSE/R2/WAPE",
        "future hold-out performance of the retrained model was not evaluated",
        "native Spark artefact != MLflow Model format / Model Registry",
    ]
    if selected == "random_forest":
        for key, value in RF_CODE_PARAMS.items():
            final_params[f"rf_{key}"] = str(value)
        param_map = spark_meta.get("paramMap") if isinstance(spark_meta.get("paramMap"), dict) else {}
        for key in ("numTrees", "maxDepth", "seed", "labelCol"):
            if key in param_map:
                final_params[f"spark_metadata_{key}"] = str(param_map[key])
        if spark_meta.get("numFeatures") is not None:
            final_params["spark_metadata_numFeatures"] = str(spark_meta["numFeatures"])
        if spark_meta.get("numTrees") is not None:
            final_params["spark_metadata_numTrees"] = str(spark_meta["numTrees"])
        if spark_meta.get("class"):
            final_params["spark_metadata_class"] = str(spark_meta["class"])
        # Cross-check code vs metadata when both exist.
        for key, expected in RF_CODE_PARAMS.items():
            observed = param_map.get(key)
            if observed is not None and observed != expected:
                raise TrackingManifestError(
                    f"Spark metadata paramMap.{key}={observed!r} differs from code {expected!r}"
                )
    elif selected == "linear_regression":
        for key, value in LR_CODE_PARAMS.items():
            final_params[f"lr_{key}"] = str(value)
    else:
        final_params["baseline_rule"] = "prediction = lag_7"

    final_artifact_dirs: tuple[str, ...] = ()
    if final_model_dir is not None:
        final_artifact_dirs = (str(final_model_dir.resolve()),)

    # Final metrics: only next-day prediction value as a tracked metric (not benchmark scores).
    final_metrics = {
        "next_day_prediction_gbp": prediction,
    }

    logical_runs.append(
        LogicalRun(
            logical_name="final-retrained-model",
            model_name=selected,
            model_stage="final_retrained",
            params=final_params,
            metrics=final_metrics,
            tags=_common_tags(
                pipeline_run_id=pipeline_run_id,
                model_name=selected,
                model_stage="final_retrained",
                fingerprint=fingerprint,
                spark_version=spark_version,
                delta_version=delta_version,
                git_commit=git_commit,
            ),
            artifact_dirs=final_artifact_dirs,
            artifact_files=(str(metrics_path.resolve()),),
            notes=tuple(final_notes),
        )
    )

    observed = {
        "metrics_json": str(metrics_path.resolve()),
        "spark_metadata_class": spark_meta.get("class"),
        "spark_metadata_sparkVersion": spark_version,
        "spark_metadata_paramMap": spark_meta.get("paramMap"),
        "spark_metadata_numFeatures": spark_meta.get("numFeatures"),
        "spark_metadata_numTrees": spark_meta.get("numTrees"),
        "retrain_rows": retrain_rows,
        "metric_units": METRIC_UNITS,
    }

    return TrackingManifest(
        experiment_name=experiment_name,
        pipeline_run_id=pipeline_run_id,
        run_dir=str(run_dir.resolve()),
        selected_model=selected,
        selection_metric="validation_mae",
        features=CODE_FEATURES,
        periods=periods,
        fingerprint=fingerprint,
        logical_runs=tuple(logical_runs),
        observed_metadata=observed,
    )


def format_dry_run_report(manifest: TrackingManifest) -> str:
    lines = [
        "DRY-RUN OK — 4 logical runs prepared; no MLflow connection opened",
        f"experiment_name={manifest.experiment_name}",
        f"pipeline_run_id={manifest.pipeline_run_id}",
        f"run_dir={manifest.run_dir}",
        f"selected_model={manifest.selected_model}",
        f"selection_metric={manifest.selection_metric}",
        f"features={list(manifest.features)}",
        f"feature_count={len(manifest.features)}",
        f"periods={manifest.periods}",
        f"manifest_fingerprint={manifest.fingerprint}",
        "mlflow_backend=not_contacted",
        "mlruns_directory=not_created",
        "spark_jvm=not_started",
    ]
    for run in manifest.logical_runs:
        lines.append("---")
        lines.append(f"logical_run={run.logical_name}")
        lines.append(f"model_name={run.model_name}")
        lines.append(f"model_stage={run.model_stage}")
        lines.append(f"metrics={run.metrics}")
        lines.append(f"params={run.params}")
        lines.append(f"tags={run.tags}")
        lines.append(f"artifact_dirs={list(run.artifact_dirs)}")
        lines.append(f"artifact_files={list(run.artifact_files)}")
        lines.append(f"notes={list(run.notes)}")
    return "\n".join(lines)
