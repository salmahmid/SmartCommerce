"""Run Salma's isolated Lambda scenario on this WSL host.

Does not modify Salma modules. Supplies local Spark-Kafka jars because WSL
cannot reach Maven. Preserves previously published Lambda report files by
copying them aside and restoring them after evidence capture.
"""

from __future__ import annotations

import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

from mlops.airflow.pipeline_config import project_root
from mlops.orchestration.compose_env import parse_compose_env


def _jar_list(jars_dir: Path) -> str:
    jars = sorted(jars_dir.glob("*.jar"))
    if not jars:
        raise RuntimeError(f"No Spark Kafka jars in {jars_dir}")
    return ",".join(str(path) for path in jars)


def main() -> int:
    root = project_root()
    evidence = root / "data" / "tmp" / "amal_3_20_lambda"
    evidence.mkdir(parents=True, exist_ok=True)
    reports = [
        root / "reports" / "ops" / "lambda_scenario_observed.json",
        root / "reports" / "ops" / "lambda_scenario_gx.json",
    ]
    backup_dir = evidence / "salma_reports_backup"
    backup_dir.mkdir(exist_ok=True)
    for path in reports:
        if path.is_file():
            shutil.copy2(path, backup_dir / path.name)

    demo_paths = [
        root / "data" / "delta" / "demo" / "lambda",
        root / "data" / "checkpoints" / "lambda_demo",
    ]
    existing = [str(path) for path in demo_paths if path.exists()]
    if existing:
        payload = {
            "status": "blocked",
            "reason": "Lambda demo paths already exist; refuse rmtree from Salma scenario",
            "existing": existing,
        }
        (evidence / "blocked.json").write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(json.dumps(payload, indent=2))
        return 2

    values = parse_compose_env(root / ".env")
    os.environ.setdefault("SMARTCOMMERCE_POSTGRES_CONTAINER", "smartcommerce-postgres-1")
    os.environ.setdefault("SMARTCOMMERCE_POSTGRES_USER", values.get("POSTGRES_USER", "smartcommerce"))
    os.environ.setdefault("SMARTCOMMERCE_POSTGRES_DB", values.get("POSTGRES_DB", "smartcommerce"))
    os.environ.setdefault(
        "SMARTCOMMERCE_POSTGRES_PASSWORD",
        values.get("POSTGRES_PASSWORD") or values.get("CONNECT_JDBC_PASSWORD") or "",
    )
    os.environ.setdefault("SMARTCOMMERCE_CONNECT_URL", "http://127.0.0.1:8083")
    os.environ.setdefault("SMARTCOMMERCE_KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    os.environ.setdefault("JAVA_HOME", "/usr/lib/jvm/java-17-openjdk-amd64")
    jars_dir = Path.home() / ".local" / "share" / "smartcommerce-spark-jars"
    os.environ["PYSPARK_SUBMIT_ARGS"] = f"--jars {_jar_list(jars_dir)} pyspark-shell"

    from data_engineering.common import spark_session

    original = spark_session.build_spark

    def build_spark_without_maven(app_name, warehouse_dir=None, extra_packages=None):
        # Kafka connector jars are supplied via PYSPARK_SUBMIT_ARGS.
        return original(app_name, warehouse_dir=warehouse_dir, extra_packages=None)

    spark_session.build_spark = build_spark_without_maven  # type: ignore[assignment]

    from data_engineering.streaming import lambda_scenario

    started = datetime.now(timezone.utc).isoformat()
    code = lambda_scenario.main()
    finished = datetime.now(timezone.utc).isoformat()

    captured = evidence / "amal_observed"
    captured.mkdir(exist_ok=True)
    for path in reports:
        if path.is_file():
            shutil.copy2(path, captured / path.name)
        backup = backup_dir / path.name
        if backup.is_file():
            shutil.copy2(backup, path)

    summary = {
        "started_at": started,
        "finished_at": finished,
        "exit_code": code,
        "wrapper": "local jars; Salma scenario logic unchanged",
        "reports_restored": True,
        "evidence_dir": str(captured),
    }
    (evidence / "wrapper_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
