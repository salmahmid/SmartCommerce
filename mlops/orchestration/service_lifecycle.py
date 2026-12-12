"""Sequential SmartCommerce service lifecycle for RAM-constrained hosts.

Uses existing Compose services only. Never ``docker compose down``, never prune,
never recreate, never pull, never start foreign containers.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path

from mlops.airflow.pipeline_config import project_root


class LifecycleError(RuntimeError):
    """Service lifecycle action failed."""


COMPOSE_FILE = "docker-compose.yml"
PROJECT = "smartcommerce"


def _compose_base(root: Path) -> list[str]:
    return [
        "docker",
        "compose",
        "-f",
        str(root / COMPOSE_FILE),
        "-p",
        PROJECT,
    ]


def _run(argv: list[str]) -> subprocess.CompletedProcess[str]:
    return subprocess.run(argv, check=False, text=True, capture_output=True)


def stop_service(root: Path, service: str) -> dict:
    allowed = {"superset", "mlflow", "grafana"}
    if service not in allowed:
        raise LifecycleError(f"Refuse stop of non-approved service {service!r}")
    completed = _run(_compose_base(root) + ["stop", service])
    if completed.returncode != 0:
        raise LifecycleError(
            f"stop {service} failed: {(completed.stderr or completed.stdout)[-400:]}"
        )
    return {"action": "stop", "service": service, "status": "ok"}


def start_existing_service(root: Path, service: str, profile: str) -> dict:
    allowed = {"mlflow": "mlops", "superset": "bi", "grafana": "monitoring"}
    if allowed.get(service) != profile:
        raise LifecycleError(f"Refuse start of {service!r} with profile {profile!r}")
    completed = _run(
        _compose_base(root)
        + [
            "--profile",
            profile,
            "up",
            "-d",
            "--no-deps",
            "--no-recreate",
            "--no-build",
            "--pull",
            "never",
            service,
        ]
    )
    if completed.returncode != 0:
        raise LifecycleError(
            f"start {service} failed: {(completed.stderr or completed.stdout)[-400:]}"
        )
    return {"action": "start", "service": service, "status": "ok"}


def wait_http(url: str, timeout_s: float = 120.0) -> dict:
    deadline = time.time() + timeout_s
    last = "not started"
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=5) as resp:
                status = getattr(resp, "status", None) or resp.getcode()
                if int(status) < 500:
                    return {"url": url, "http_status": int(status)}
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last = str(exc)
        time.sleep(2)
    raise LifecycleError(f"HTTP wait failed for {url}: {last}")


def prepare_spark_capacity(root: Path | None = None) -> dict:
    root = Path(root) if root is not None else project_root()
    stopped = [
        stop_service(root, "superset"),
        stop_service(root, "mlflow"),
    ]
    return {
        "action": "prepare_spark_capacity",
        "stopped": stopped,
        "kept": ["postgres", "grafana", "airflow-local"],
    }


def ensure_mlflow(root: Path | None = None, tracking_uri: str = "http://127.0.0.1:5000") -> dict:
    root = Path(root) if root is not None else project_root()
    started = start_existing_service(root, "mlflow", "mlops")
    health = wait_http(tracking_uri.rstrip("/") + "/health")
    return {"action": "ensure_mlflow", "started": started, "health": health}


def restore_superset(root: Path | None = None) -> dict:
    root = Path(root) if root is not None else project_root()
    started = start_existing_service(root, "superset", "bi")
    health = wait_http("http://127.0.0.1:8088/health")
    return {"action": "restore_superset", "started": started, "health": health}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--action",
        required=True,
        choices=(
            "prepare-spark-capacity",
            "ensure-mlflow",
            "restore-superset",
            "stop-mlflow",
        ),
    )
    parser.add_argument("--publication-mode", choices=("dry-run", "live"), default="dry-run")
    args = parser.parse_args(argv)
    try:
        if args.action == "prepare-spark-capacity":
            result = prepare_spark_capacity()
        elif args.action == "ensure-mlflow":
            if args.publication_mode != "live":
                result = {
                    "action": "ensure_mlflow",
                    "skipped": True,
                    "reason": "dry-run publication does not require MLflow",
                }
            else:
                result = ensure_mlflow()
        elif args.action == "stop-mlflow":
            result = stop_service(project_root(), "mlflow")
        else:
            result = restore_superset()
        print(json.dumps(result, indent=2))
        return 0
    except LifecycleError as exc:
        print(f"ERROR: {exc}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
