"""Track SmartCommerce forecast experiments in MLflow.

Dry-run validates artefacts and prepares four logical runs without importing or
contacting MLflow. Real publication requires an explicit MLFLOW_TRACKING_URI and
a deferred import of the external ``mlflow`` package (not ``mlops.mlflow``).
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from mlops.mlflow.tracking_manifest import (
    LogicalRun,
    TrackingManifest,
    TrackingManifestError,
    build_tracking_manifest,
    format_dry_run_report,
)

TRACKING_URI_ENV = "MLFLOW_TRACKING_URI"
DEFAULT_EXPERIMENT = "smartcommerce-sales-forecast"


class TrackingConfigError(ValueError):
    """Invalid or missing MLflow tracking configuration."""


class TrackingConflictError(RuntimeError):
    """An existing MLflow run conflicts with the prepared manifest."""


class MLflowMissingError(RuntimeError):
    """External mlflow package is not installed."""


def require_external_mlflow():
    """Import the top-level ``mlflow`` package lazily (not ``mlops.mlflow``)."""
    try:
        import importlib

        return importlib.import_module("mlflow")
    except ImportError as exc:
        raise MLflowMissingError(
            "External package 'mlflow' is not installed. Dry-run does not need it. "
            "Real tracking requires installing mlflow after collective version validation."
        ) from exc


def _redact_tracking_uri(uri: str) -> str:
    """Return a log-safe tracking URI without userinfo secrets."""
    parsed = urlparse(uri)
    if parsed.username or parsed.password:
        host = parsed.hostname or ""
        port = f":{parsed.port}" if parsed.port else ""
        return f"{parsed.scheme}://***@{host}{port}{parsed.path}"
    return uri


def load_tracking_uri(environ: dict[str, str] | None = None) -> str:
    env = os.environ if environ is None else environ
    uri = (env.get(TRACKING_URI_ENV) or "").strip()
    if not uri:
        raise TrackingConfigError(
            f"{TRACKING_URI_ENV} is required for real MLflow publication. "
            "Refusing to default to a local ./mlruns directory."
        )
    if uri in {".", "./", "./mlruns", "mlruns", "file:mlruns", "file:./mlruns"}:
        raise TrackingConfigError(
            f"{TRACKING_URI_ENV}={uri!r} would create an in-repo mlruns store; "
            "configure an explicit external or approved file URI instead."
        )
    return uri


def _run_search_filter(pipeline_run_id: str, logical_name: str) -> str:
    # MLflow filter syntax for tags.
    return (
        f"tags.pipeline_run_id = '{pipeline_run_id}' "
        f"AND tags.logical_name = '{logical_name}'"
    )


def _metrics_conflict(existing: dict[str, float], prepared: dict[str, float]) -> bool:
    if set(existing) != set(prepared):
        return True
    for key, value in prepared.items():
        if abs(float(existing[key]) - float(value)) > 1e-9:
            return True
    return False


def _find_existing_runs(mlflow_client, experiment_id: str, pipeline_run_id: str, logical_name: str):
    return mlflow_client.search_runs(
        experiment_ids=[experiment_id],
        filter_string=_run_search_filter(pipeline_run_id, logical_name),
        max_results=50,
    )


def _publish_logical_run(mlflow_mod, experiment_id: str, run: LogicalRun, manifest: TrackingManifest) -> dict[str, Any]:
    client = mlflow_mod.tracking.MlflowClient()
    existing = _find_existing_runs(
        client, experiment_id, manifest.pipeline_run_id, run.logical_name
    )

    finished = [item for item in existing if item.info.status == "FINISHED"]
    unfinished = [item for item in existing if item.info.status != "FINISHED"]

    if unfinished:
        ids = [item.info.run_id for item in unfinished]
        raise TrackingConflictError(
            f"Incomplete/failed MLflow runs already exist for {run.logical_name}: {ids}. "
            "Resolve or delete them before replaying."
        )

    tags = dict(run.tags)
    tags["logical_name"] = run.logical_name
    tags["experiment_correlation_id"] = manifest.pipeline_run_id

    if finished:
        # Idempotence: identical fingerprint => no-op; otherwise conflict.
        for item in finished:
            prior_fp = (item.data.tags or {}).get("manifest_fingerprint")
            if prior_fp == manifest.fingerprint and not _metrics_conflict(
                dict(item.data.metrics or {}), run.metrics
            ):
                return {
                    "logical_name": run.logical_name,
                    "status": "unchanged",
                    "mlflow_run_id": item.info.run_id,
                }
        raise TrackingConflictError(
            f"Finished MLflow run(s) for {run.logical_name} exist with incompatible "
            "manifest fingerprint or metrics; refusing silent overwrite."
        )

    with mlflow_mod.start_run(experiment_id=experiment_id, run_name=run.logical_name) as active:
        mlflow_mod.set_tags(tags)
        mlflow_mod.log_params(run.params)
        if run.metrics:
            mlflow_mod.log_metrics(run.metrics)
        for path in run.artifact_files:
            mlflow_mod.log_artifact(path)
        for path in run.artifact_dirs:
            # Directory publish of native Spark ML or prediction parquet trees.
            # This is NOT mlflow.spark.log_model / Model Registry registration.
            mlflow_mod.log_artifacts(path, artifact_path=Path(path).name)
        return {
            "logical_name": run.logical_name,
            "status": "created",
            "mlflow_run_id": active.info.run_id,
        }


def publish_manifest(manifest: TrackingManifest) -> dict[str, Any]:
    """Publish four logical runs to a configured MLflow tracking server.

    Not atomic across runs: a mid-loop failure can leave earlier runs committed.
    """
    uri = load_tracking_uri()
    mlflow_mod = require_external_mlflow()
    mlflow_mod.set_tracking_uri(uri)
    experiment = mlflow_mod.set_experiment(manifest.experiment_name)
    experiment_id = experiment.experiment_id

    results = []
    try:
        for logical_run in manifest.logical_runs:
            results.append(_publish_logical_run(mlflow_mod, experiment_id, logical_run, manifest))
    except Exception:
        # Individual runs opened with start_run context are closed by MLflow;
        # surface the failure without claiming global atomicity.
        raise

    return {
        "status": "published",
        "tracking_uri": _redact_tracking_uri(uri),
        "experiment_name": manifest.experiment_name,
        "experiment_id": experiment_id,
        "pipeline_run_id": manifest.pipeline_run_id,
        "manifest_fingerprint": manifest.fingerprint,
        "runs": results,
        "atomicity": "per-run only; not a global four-run transaction",
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--run-id", required=True, help="Correlation / pipeline run id")
    parser.add_argument(
        "--experiment-name",
        default=DEFAULT_EXPERIMENT,
        help=f"MLflow experiment name (default: {DEFAULT_EXPERIMENT})",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and print logical runs without contacting MLflow",
    )
    args = parser.parse_args(argv)

    try:
        manifest = build_tracking_manifest(
            run_dir=args.run_dir,
            pipeline_run_id=args.run_id,
            experiment_name=args.experiment_name,
        )
        if args.dry_run:
            print(format_dry_run_report(manifest))
            return 0
        result = publish_manifest(manifest)
        print(json.dumps(result, indent=2, default=str))
        return 0
    except (
        TrackingManifestError,
        TrackingConfigError,
        TrackingConflictError,
        MLflowMissingError,
        FileNotFoundError,
    ) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
