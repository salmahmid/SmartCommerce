"""Copy validated artefacts into a new run directory without mutating sources.

Replay is **not** a full Spark pipeline. Historical artefacts stay read-only.
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from mlops.airflow.pipeline_config import project_root, sanitize_run_id


class ReplayError(RuntimeError):
    """Unsafe or incomplete replay."""


HISTORICAL_ARTEFACT_DIRNAME = "amal_run_5hSVrqrl"
RESERVED_RUN_IDS = {HISTORICAL_ARTEFACT_DIRNAME, "amal-historical-validation"}


def _copy_tree(src: Path, dst: Path) -> None:
    if dst.exists():
        raise ReplayError(f"Refuse overwrite of existing replay destination: {dst}")
    shutil.copytree(src, dst)


def replay_into_run_dir(
    *,
    run_id: str,
    run_dir: Path,
    source_dir: Path,
    metrics_source: Path,
) -> dict:
    run_id = sanitize_run_id(run_id)
    if run_id in RESERVED_RUN_IDS:
        raise ReplayError(f"run_id {run_id!r} is reserved for historical artefacts")
    run_dir = Path(run_dir)
    source_dir = Path(source_dir)
    metrics_source = Path(metrics_source)
    if ".." in run_dir.parts or ".." in source_dir.parts:
        raise ReplayError("paths must not contain '..'")
    if run_dir.resolve() == source_dir.resolve():
        raise ReplayError("replay destination must differ from source artefacts")
    if HISTORICAL_ARTEFACT_DIRNAME in run_dir.parts:
        raise ReplayError("refuse writing into historical artefact directory")

    cube_src = source_dir / "cube"
    ml_src = source_dir / "ml"
    if not cube_src.is_dir() or not ml_src.is_dir():
        raise ReplayError(f"source artefacts incomplete: {source_dir}")
    if not (ml_src / "metrics.json").is_file():
        raise ReplayError(f"missing metrics.json under {ml_src}")
    if not metrics_source.is_file():
        raise ReplayError(f"missing metrics snapshot: {metrics_source}")

    run_dir.mkdir(parents=True, exist_ok=True)
    _copy_tree(cube_src, run_dir / "cube")
    _copy_tree(ml_src, run_dir / "ml")
    dest_metrics = run_dir / "pipeline_metrics.json"
    if dest_metrics.exists():
        raise ReplayError(f"Refuse overwrite of {dest_metrics}")
    shutil.copy2(metrics_source, dest_metrics)
    marker = run_dir / ".smartcommerce_replay"
    marker.write_text("replay_not_full_pipeline\n", encoding="utf-8")
    return {
        "run_id": run_id,
        "run_dir": str(run_dir),
        "source_dir": str(source_dir),
        "mode": "replay",
        "full_pipeline": False,
        "note": "Artefact replay is not a complete Spark pipeline execution",
    }


def default_historical_source(root: Path | None = None) -> Path:
    base = Path(root) if root is not None else project_root()
    return base / "data" / "tmp" / HISTORICAL_ARTEFACT_DIRNAME


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--source-dir", type=Path)
    parser.add_argument(
        "--metrics-source",
        type=Path,
        default=Path("reports/ops/pipeline_metrics.json"),
    )
    args = parser.parse_args(argv)
    source = args.source_dir or default_historical_source()
    try:
        result = replay_into_run_dir(
            run_id=args.run_id,
            run_dir=args.run_dir,
            source_dir=source,
            metrics_source=args.metrics_source,
        )
    except (ReplayError, ValueError) as exc:
        print(f"ERROR: {exc}")
        return 1
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
