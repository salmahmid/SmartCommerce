"""Preflight checks for SmartCommerce orchestration (stdlib only)."""

from __future__ import annotations

import argparse
import json
import os
import socket
import sys
import urllib.error
import urllib.request
from pathlib import Path
from urllib.parse import urlparse

from mlops.airflow.pipeline_config import (
    LIVE_BI_ENV,
    LIVE_MLFLOW_ENV,
    PipelineConfigError,
    project_root,
    sanitize_run_id,
)


class PreflightError(RuntimeError):
    """Raised when a preflight check fails."""


def default_bronze_stream_path(root: Path | None = None) -> Path:
    """Canonical Bronze Streaming path (matches data_engineering.common.paths)."""
    base = Path(root) if root is not None else project_root()
    return base / "data" / "delta" / "bronze" / "retail_stream"


def is_existing_delta_table(path: Path) -> bool:
    """True when *path* is a real Delta table (non-empty ``_delta_log``).

    An absent path, a plain empty directory, or a directory without ``_delta_log``
    content is **not** treated as a Delta table.
    """
    path = Path(path)
    if not path.exists() or not path.is_dir():
        return False
    delta_log = path / "_delta_log"
    if not delta_log.is_dir():
        return False
    try:
        next(delta_log.iterdir())
    except StopIteration:
        return False
    return True


def check_historical_bronze_stream_isolation(
    bronze_stream: Path | None = None,
    *,
    root: Path | None = None,
) -> dict:
    """Fail closed when historical mode would reconcile an existing stream table.

    Does **not** delete, move, or reset the table. Kafka mode callers must not
    invoke this check.
    """
    path = Path(bronze_stream) if bronze_stream is not None else default_bronze_stream_path(root)
    exists_as_delta = is_existing_delta_table(path)
    empty_or_absent = (not path.exists()) or (
        path.is_dir() and not any(path.iterdir()) and not exists_as_delta
    )
    result = {
        "bronze_stream_path": str(path),
        "path_exists": path.exists(),
        "is_delta_table": exists_as_delta,
        "empty_or_absent": bool(empty_or_absent and not exists_as_delta),
        "action": "none",
    }
    if exists_as_delta:
        raise PreflightError(
            "Historical mode refused: Bronze Streaming Delta table already exists at "
            f"{path}. Silver would auto-reconcile stream rows into the batch path, "
            "making a pure historical run ambiguous. Do not delete this table from "
            "preflight. Use ingestion_mode=kafka for Lambda/stream work, or isolate "
            "the lakehouse on a dedicated machine/volume before historical batch."
        )
    result["action"] = "allow_historical"
    result["note"] = (
        "No Bronze Streaming Delta table detected; historical mode may proceed"
    )
    return result


def _tcp_check(host: str, port: int, timeout: float = 3.0) -> None:
    probe = socket.create_connection((host, port), timeout=timeout)
    probe.close()


def check_kafka_services(bootstrap: str, connect_url: str) -> dict:
    host_port = bootstrap.split(",")[0].strip()
    if ":" not in host_port:
        raise PreflightError(f"Invalid kafka bootstrap: {bootstrap!r}")
    host, port_s = host_port.rsplit(":", 1)
    try:
        port = int(port_s)
    except ValueError as exc:
        raise PreflightError(f"Invalid kafka bootstrap port in {bootstrap!r}") from exc
    try:
        _tcp_check(host, port)
    except OSError as exc:
        raise PreflightError(f"Kafka bootstrap unreachable at {host}:{port}: {exc}") from exc

    parsed = urlparse(connect_url)
    if parsed.scheme not in {"http", "https"} or not parsed.hostname:
        raise PreflightError(f"Invalid Connect URL: {connect_url!r}")
    try:
        with urllib.request.urlopen(connect_url.rstrip("/") + "/", timeout=5) as resp:
            status = getattr(resp, "status", None) or resp.getcode()
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise PreflightError(f"Kafka Connect unreachable at {connect_url}: {exc}") from exc
    return {"kafka": "ok", "connect_http_status": status}


def check_kafka_connector(connect_url: str, connector_name: str) -> dict:
    base = connect_url.rstrip("/")
    status_url = f"{base}/connectors/{connector_name}/status"
    try:
        with urllib.request.urlopen(status_url, timeout=5) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        raise PreflightError(
            f"Connector {connector_name} status HTTP {exc.code}; "
            "activation remains an external prerequisite"
        ) from exc
    except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
        raise PreflightError(f"Failed to query connector status: {exc}") from exc

    connector_state = (payload.get("connector") or {}).get("state")
    tasks = payload.get("tasks") or []
    if connector_state != "RUNNING":
        raise PreflightError(
            f"Connector {connector_name} state={connector_state!r}, expected RUNNING"
        )
    if not tasks:
        raise PreflightError(f"Connector {connector_name} has no tasks")
    bad = [task for task in tasks if task.get("state") != "RUNNING"]
    if bad:
        raise PreflightError(
            f"Connector {connector_name} has non-RUNNING tasks: {bad}"
        )
    return {
        "connector": connector_name,
        "connector_state": connector_state,
        "tasks": len(tasks),
        "note": "HTTP status proves RUNNING states; not a substitute for data flow SLAs",
    }


def _env_present(names: tuple[str, ...]) -> list[str]:
    missing = []
    for name in names:
        value = os.environ.get(name)
        if value is None or value == "":
            missing.append(name)
    return missing


def check_pipeline(
    ingestion_mode: str,
    publication_mode: str,
    run_id: str,
    *,
    bronze_stream: Path | None = None,
    root: Path | None = None,
    acquire_lock: bool = False,
    persist_lock: bool = False,
) -> dict:
    sanitize_run_id(run_id)
    missing: list[str] = []
    if publication_mode == "live":
        missing.extend(_env_present(LIVE_BI_ENV))
        missing.extend(_env_present(LIVE_MLFLOW_ENV))
    # Do not print secret values — only names.
    if missing:
        raise PreflightError(
            "Missing required live environment variables: " + ", ".join(missing)
        )

    notes = [
        "Analytics/ML retries disabled: exclusive output directories",
        "Do not use scripts/09_lambda_demo.sh in e2e",
        "Shared MLOps run lock does not cover manual Salma/Soumia scripts",
        "Airflow max_active_runs=1 / max_active_tasks=1 remain primary concurrency guards",
    ]
    isolation: dict | None = None
    if ingestion_mode == "historical":
        isolation = check_historical_bronze_stream_isolation(
            bronze_stream, root=root
        )
        notes.append(
            "historical bronze-stream isolation enforced "
            "(fail if Delta table exists; never delete)"
        )
        notes.append("historical mode is not a full Lambda validation")
    else:
        notes.append(
            "kafka mode preserves Bronze Streaming; historical isolation check skipped"
        )

    lock_info: dict | None = None
    if acquire_lock:
        from mlops.orchestration.run_lock import acquire_mlops_run_lock

        # persist_lock=True keeps the file for the whole DAG (separate Bash processes).
        lock_info = acquire_mlops_run_lock(
            run_id=run_id, root=root, persist=persist_lock
        )
        notes.append(
            "run lock acquired "
            + ("persist=True (DAG-scoped)" if persist_lock else "process-scoped")
        )

    return {
        "ingestion_mode": ingestion_mode,
        "publication_mode": publication_mode,
        "run_id": run_id,
        "live_env_ok": publication_mode != "live" or not missing,
        "bronze_stream_isolation": isolation,
        "run_lock": lock_info,
        "notes": notes,
    }


def release_pipeline_lock(run_id: str, *, root: Path | None = None) -> dict:
    sanitize_run_id(run_id)
    from mlops.orchestration.run_lock import release_mlops_run_lock_for_run

    return release_mlops_run_lock_for_run(run_id, root=root)


def check_init_run_dir(run_dir: Path) -> dict:
    run_dir = Path(run_dir)
    if ".." in run_dir.parts:
        raise PreflightError(f"run_dir must not contain '..': {run_dir}")
    cube = run_dir / "cube"
    ml = run_dir / "ml"
    if cube.exists() or ml.exists():
        # Refuse silent overwrite / exclusive-create collisions.
        raise PreflightError(
            f"Exclusive analytics outputs already exist under {run_dir}. "
            "Refuse automatic deletion; choose a new run_id or clean manually."
        )
    run_dir.mkdir(parents=True, exist_ok=True)
    marker = run_dir / ".smartcommerce_run"
    if not marker.exists():
        marker.write_text("smartcommerce_e2e\n", encoding="utf-8")
    return {"run_dir": str(run_dir), "created_or_existing_empty": True}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        required=True,
        choices=(
            "pipeline",
            "init-run-dir",
            "kafka-services",
            "kafka-connector",
            "historical-isolation",
            "release-lock",
        ),
    )
    parser.add_argument("--ingestion-mode", choices=("historical", "kafka"))
    parser.add_argument("--publication-mode", choices=("dry-run", "live"))
    parser.add_argument("--run-id")
    parser.add_argument("--run-dir", type=Path)
    parser.add_argument("--bronze-stream", type=Path)
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--connect-url", default="http://localhost:8083")
    parser.add_argument("--connector-name", default="smartcommerce-transactions-raw")
    parser.add_argument(
        "--acquire-lock",
        action="store_true",
        help="Acquire shared MLOps run lock (does not cover manual scripts)",
    )
    parser.add_argument(
        "--persist-lock",
        action="store_true",
        help="Keep lock file after this process exits (DAG-scoped; release via release-lock)",
    )
    args = parser.parse_args(argv)

    try:
        if args.check == "pipeline":
            if not args.ingestion_mode or not args.publication_mode or not args.run_id:
                raise PreflightError(
                    "pipeline check requires --ingestion-mode --publication-mode --run-id"
                )
            result = check_pipeline(
                args.ingestion_mode,
                args.publication_mode,
                args.run_id,
                bronze_stream=args.bronze_stream,
                acquire_lock=args.acquire_lock,
                persist_lock=args.persist_lock,
            )
        elif args.check == "release-lock":
            if not args.run_id:
                raise PreflightError("release-lock requires --run-id")
            result = release_pipeline_lock(args.run_id)
        elif args.check == "historical-isolation":
            result = check_historical_bronze_stream_isolation(args.bronze_stream)
        elif args.check == "init-run-dir":
            if args.run_dir is None:
                raise PreflightError("init-run-dir requires --run-dir")
            result = check_init_run_dir(args.run_dir)
        elif args.check == "kafka-services":
            result = check_kafka_services(args.bootstrap, args.connect_url)
        else:
            result = check_kafka_connector(args.connect_url, args.connector_name)
        print(json.dumps(result, indent=2))
        return 0
    except (PreflightError, PipelineConfigError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
