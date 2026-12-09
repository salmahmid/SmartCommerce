"""Structural validation helpers for orchestrated runs (no Spark by default)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


class ValidateRunError(RuntimeError):
    """Raised when run validation fails."""


def validate_gold_path(gold: Path, expected_count: int | None = None) -> dict:
    gold = Path(gold)
    if not gold.exists():
        raise ValidateRunError(f"Gold path missing: {gold}")
    if not (gold / "_delta_log").is_dir():
        raise ValidateRunError(f"Gold path is not a Delta table: {gold}")
    result = {
        "gold": str(gold),
        "delta_log_present": True,
        "expected_count": expected_count,
        "count_check": "RUNTIME VALIDATION PENDING (requires Spark)",
        "status": "path_ok",
    }
    return result


def _require_dir_with_parquet(path: Path, label: str) -> None:
    if not path.is_dir():
        raise ValidateRunError(f"Missing {label} directory: {path}")
    if not list(path.glob("**/*.parquet")) and not list(path.glob("*.parquet")):
        # Spark may nest parts; also accept success marker with parts.
        parts = list(path.rglob("part-*.parquet"))
        if not parts:
            raise ValidateRunError(f"No parquet files under {label}: {path}")


def validate_final_run(
    run_dir: Path,
    run_id: str,
    publication_mode: str,
    versioned_metrics: Path,
) -> dict:
    run_dir = Path(run_dir)
    if not run_id or not str(run_id).strip():
        raise ValidateRunError("run_id is required")
    if ".." in run_dir.parts:
        raise ValidateRunError(f"run_dir must not contain '..': {run_dir}")

    cube = run_dir / "cube"
    ml = run_dir / "ml"
    metrics = run_dir / "pipeline_metrics.json"
    _require_dir_with_parquet(cube, "cube")
    if not (ml / "metrics.json").is_file():
        raise ValidateRunError(f"Missing ML metrics.json under {ml}")
    for model in ("seasonal_lag_7", "linear_regression", "random_forest"):
        _require_dir_with_parquet(ml / "test_predictions" / model, f"predictions/{model}")
    if not metrics.is_file():
        raise ValidateRunError(f"Missing run metrics snapshot: {metrics}")

    # Ensure we did not instruct tasks to overwrite the versioned report path.
    if metrics.resolve() == Path(versioned_metrics).resolve():
        raise ValidateRunError(
            "Run metrics path collides with versioned reports/ops/pipeline_metrics.json"
        )

    payload = json.loads(metrics.read_text(encoding="utf-8"))
    if payload.get("grain") != "aggregate_counts_only":
        raise ValidateRunError("pipeline metrics grain mismatch")

    ml_metrics = json.loads((ml / "metrics.json").read_text(encoding="utf-8"))
    if "selected_by_validation_mae" not in ml_metrics or "next_day" not in ml_metrics:
        raise ValidateRunError("ML metrics.json missing selection/next_day")

    status = (
        "dry_run_validated"
        if publication_mode == "dry-run"
        else "live_publication_completed"
    )
    return {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "publication_mode": publication_mode,
        "status": status,
        "note": (
            "dry-run publication is not a live insert"
            if publication_mode == "dry-run"
            else "live mode assumes upstream publish tasks succeeded"
        ),
        "versioned_metrics_path": str(versioned_metrics),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", choices=("gold", "final"), required=True)
    parser.add_argument("--gold", type=Path)
    parser.add_argument("--expected-count", type=int)
    parser.add_argument("--run-dir", type=Path)
    parser.add_argument("--run-id")
    parser.add_argument("--publication-mode", choices=("dry-run", "live"))
    parser.add_argument(
        "--versioned-metrics",
        type=Path,
        default=Path("reports/ops/pipeline_metrics.json"),
    )
    args = parser.parse_args(argv)
    try:
        if args.stage == "gold":
            if args.gold is None:
                raise ValidateRunError("--gold is required for gold stage")
            result = validate_gold_path(args.gold, args.expected_count)
        else:
            if args.run_dir is None or not args.run_id or not args.publication_mode:
                raise ValidateRunError(
                    "final stage requires --run-dir --run-id --publication-mode"
                )
            result = validate_final_run(
                args.run_dir,
                args.run_id,
                args.publication_mode,
                args.versioned_metrics,
            )
        print(json.dumps(result, indent=2))
        return 0
    except (ValidateRunError, OSError, json.JSONDecodeError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
