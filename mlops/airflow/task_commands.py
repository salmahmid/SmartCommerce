"""Build subprocess-safe argv lists for SmartCommerce pipeline tasks."""

from __future__ import annotations

import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence

from mlops.airflow.pipeline_config import FORBIDDEN_DEMO_SCRIPT, PipelineConfig


@dataclass(frozen=True)
class TaskCommand:
    task_id: str
    argv: tuple[str, ...]
    description: str
    requires_spark: bool = False
    requires_kafka: bool = False
    requires_network: bool = False
    publication: bool = False

    def as_list(self) -> list[str]:
        return list(self.argv)

    def shell_joined(self) -> str:
        """POSIX-safe joining for BashOperator; never interpolate secrets."""
        return " ".join(shlex.quote(part) for part in self.argv)


def _python(config: PipelineConfig) -> str:
    """Spark / Data Engineering interpreter. Never create host .venv (FIX-01)."""
    from mlops.orchestration.runtime_python import resolve_spark_python

    try:
        return str(resolve_spark_python(config.project_root))
    except Exception:
        # Plan-only hosts without SMARTCOMMERCE_VENV still document the conventional path.
        return str(config.project_root / ".venv" / "bin" / "python")


def _publish_python(config: PipelineConfig) -> str:
    """BI / MLflow / monitoring / orchestration-stdlib interpreter."""
    from mlops.orchestration.runtime_python import resolve_publish_python

    try:
        return str(resolve_publish_python(config.project_root))
    except Exception:
        return str(
            Path.home() / ".venvs" / "smartcommerce-mlops-publish" / "bin" / "python"
        )


def assert_safe_path_arg(path: Path | str, *, label: str) -> str:
    text = str(path)
    if ".." in Path(text).parts:
        raise ValueError(f"{label} must not contain '..' path segments: {text}")
    if "\n" in text or "\r" in text or "\0" in text:
        raise ValueError(f"{label} contains illegal control characters")
    return text


def build_env_prefix_argv(config: PipelineConfig) -> list[str]:
    """Return argv fragment that only documents required env keys (not secrets)."""
    # Used in plan output; actual env is injected by the worker / Bash wrapper.
    keys = ["SMARTCOMMERCE_ROOT", "JAVA_HOME", "PYSPARK_PYTHON", "PYTHONPATH"]
    return keys


def bronze_batch_command(config: PipelineConfig) -> TaskCommand:
    argv = [_python(config), "-m", "data_engineering.bronze.ingest_batch"]
    if config.isolate_outputs:
        argv.extend(
            [
                "--target",
                assert_safe_path_arg(config.bronze_batch, label="bronze_batch"),
                "--staging",
                assert_safe_path_arg(
                    config.run_dir / "staging" / "online_retail.parquet",
                    label="staging",
                ),
            ]
        )
    return TaskCommand(
        task_id="bronze_batch",
        argv=tuple(argv),
        description="Land Online Retail II workbook into isolated or canonical Bronze batch Delta",
        requires_spark=True,
    )


def bronze_kafka_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="bronze_kafka",
        argv=(
            _python(config),
            "-m",
            "mlops.orchestration.run_ingest_kafka_local",
            "--bootstrap",
            config.kafka_bootstrap,
            "--topic",
            config.kafka_topic,
            "--target",
            assert_safe_path_arg(config.bronze_stream, label="bronze_stream"),
            "--checkpoint",
            assert_safe_path_arg(config.kafka_checkpoint, label="kafka_checkpoint"),
        ),
        description=(
            "Structured Streaming availableNow Kafka ingest into bronze/retail_stream "
            "(stops after available offsets; not a continuous streaming service)"
        ),
        requires_spark=True,
        requires_kafka=True,
        requires_network=True,
    )


def silver_command(config: PipelineConfig) -> TaskCommand:
    argv = [_python(config), "-m", "data_engineering.silver.build_silver"]
    if config.isolate_outputs:
        argv.extend(
            [
                "--batch",
                assert_safe_path_arg(config.bronze_batch, label="bronze_batch"),
                "--stream",
                assert_safe_path_arg(config.bronze_stream, label="bronze_stream"),
                "--silver",
                assert_safe_path_arg(config.silver_path, label="silver"),
                "--quarantine",
                assert_safe_path_arg(config.quarantine_path, label="quarantine"),
                "--gx-report",
                assert_safe_path_arg(config.gx_report_path, label="gx_report"),
            ]
        )
    return TaskCommand(
        task_id="silver",
        argv=tuple(argv),
        description=(
            "Reconcile Bronze batch+stream, quarantine structural failures, GX on accepted"
        ),
        requires_spark=True,
    )


def gold_command(config: PipelineConfig) -> TaskCommand:
    argv = [_python(config), "-m", "data_engineering.gold.build_gold"]
    if config.isolate_outputs:
        argv.extend(
            [
                "--silver",
                assert_safe_path_arg(config.silver_path, label="silver"),
                "--gold",
                assert_safe_path_arg(config.gold_path, label="gold"),
            ]
        )
    return TaskCommand(
        task_id="gold",
        argv=tuple(argv),
        description="Publish gold/fact_order_line from Silver accepted rows",
        requires_spark=True,
    )


def analytics_kpis_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _python(config),
        "-m",
        "analytics_ml.kpis",
        "--gold",
        assert_safe_path_arg(config.gold_path, label="gold"),
        "--cube-output",
        assert_safe_path_arg(config.cube_dir, label="cube_dir"),
    ]
    if config.expected_gold_count is not None:
        argv.extend(["--expected-count", str(config.expected_gold_count)])
    return TaskCommand(
        task_id="analytics_kpis",
        argv=tuple(argv),
        description="Build Analytics cube Parquet under the run directory",
        requires_spark=True,
    )


def analytics_forecast_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="analytics_forecast",
        argv=(
            _python(config),
            "-m",
            "analytics_ml.forecast",
            "--gold",
            assert_safe_path_arg(config.gold_path, label="gold"),
            "--last-complete-date",
            config.last_complete_date.isoformat(),
            "--output",
            assert_safe_path_arg(config.ml_dir, label="ml_dir"),
        ),
        description=(
            "Train/evaluate forecast models and write ml/ artefacts "
            "(output directory must not already exist)"
        ),
        requires_spark=True,
    )


def collect_metrics_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="collect_pipeline_metrics",
        argv=(
            _python(config),
            "-m",
            "mlops.orchestration.collect_run_metrics",
            "--output",
            assert_safe_path_arg(config.metrics_path, label="metrics_path"),
            "--bronze-batch",
            assert_safe_path_arg(config.bronze_batch, label="bronze_batch"),
            "--bronze-stream",
            assert_safe_path_arg(config.bronze_stream, label="bronze_stream"),
            "--silver",
            assert_safe_path_arg(config.silver_path, label="silver"),
            "--quarantine",
            assert_safe_path_arg(config.quarantine_path, label="quarantine"),
            "--gold",
            assert_safe_path_arg(config.gold_path, label="gold"),
        ),
        description=(
            "Write aggregate pipeline_metrics.json into the run directory "
            "from isolated or configured Delta paths "
            "(does not overwrite reports/ops/pipeline_metrics.json)"
        ),
        requires_spark=True,
    )


def publish_bi_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _publish_python(config),
        "-m",
        "mlops.bi.publish_to_postgres",
        "--run-dir",
        assert_safe_path_arg(config.run_dir, label="run_dir"),
        "--run-id",
        config.run_id,
    ]
    if config.publication_mode == "dry-run":
        argv.append("--dry-run")
    return TaskCommand(
        task_id="publish_bi",
        argv=tuple(argv),
        description="Publish cube/predictions/forecast to PostgreSQL BI schema",
        publication=True,
        requires_network=config.publication_mode == "live",
    )


def publish_mlflow_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _publish_python(config),
        "-m",
        "mlops.mlflow.track_experiment",
        "--run-dir",
        assert_safe_path_arg(config.run_dir, label="run_dir"),
        "--run-id",
        config.run_id,
        "--experiment-name",
        config.experiment_name,
    ]
    if config.publication_mode == "dry-run":
        argv.append("--dry-run")
    return TaskCommand(
        task_id="publish_mlflow",
        argv=tuple(argv),
        description="Track four logical MLflow runs from ML artefacts",
        publication=True,
        requires_network=config.publication_mode == "live",
    )


def publish_monitoring_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _publish_python(config),
        "-m",
        "mlops.monitoring.publish_metrics",
        "--input",
        assert_safe_path_arg(config.metrics_path, label="metrics_path"),
    ]
    if config.publication_mode == "dry-run":
        argv.append("--dry-run")
    return TaskCommand(
        task_id="publish_monitoring",
        argv=tuple(argv),
        description="Publish pipeline metrics snapshot for Grafana",
        publication=True,
        requires_network=config.publication_mode == "live",
    )


def kafka_services_check_command(config: PipelineConfig) -> TaskCommand:
    # Lightweight stdlib checker shipped with orchestration helpers.
    return TaskCommand(
        task_id="kafka_services_check",
        argv=(
            _publish_python(config),
            "-m",
            "mlops.orchestration.preflight",
            "--check",
            "kafka-services",
            "--bootstrap",
            config.kafka_bootstrap,
            "--connect-url",
            config.kafka_connect_url,
        ),
        description="Verify Kafka bootstrap TCP and Connect HTTP reachability",
        requires_kafka=True,
        requires_network=True,
    )


def kafka_connector_check_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="kafka_connector_check",
        argv=(
            _publish_python(config),
            "-m",
            "mlops.orchestration.preflight",
            "--check",
            "kafka-connector",
            "--connect-url",
            config.kafka_connect_url,
            "--connector-name",
            "smartcommerce-transactions-raw",
        ),
        description=(
            "Verify JDBC source connector and tasks are RUNNING "
            "(HTTP /connectors status; activation remains an external prerequisite)"
        ),
        requires_kafka=True,
        requires_network=True,
    )


def preflight_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _publish_python(config),
        "-m",
        "mlops.orchestration.preflight",
        "--check",
        "pipeline",
        "--ingestion-mode",
        config.ingestion_mode,
        "--publication-mode",
        config.publication_mode,
        "--run-id",
        config.run_id,
        "--bronze-stream",
        assert_safe_path_arg(config.bronze_stream, label="bronze_stream"),
        "--acquire-lock",
        "--persist-lock",
    ]
    return TaskCommand(
        task_id="preflight",
        argv=tuple(argv),
        description=(
            "Validate configuration, historical isolation, acquire DAG-scoped run lock"
        ),
    )


def release_run_lock_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="release_run_lock",
        argv=(
            _publish_python(config),
            "-m",
            "mlops.orchestration.preflight",
            "--check",
            "release-lock",
            "--run-id",
            config.run_id,
        ),
        description="Release persistent MLOps run lock for this run_id (ALL_DONE cleanup leaf)",
    )


def pipeline_complete_command(config: PipelineConfig) -> TaskCommand:
    """Plan-only placeholder for the DAG EmptyOperator success leaf."""
    return TaskCommand(
        task_id="pipeline_complete",
        argv=("true",),
        description=(
            "EmptyOperator terminal success gate (ALL_SUCCESS); "
            "sibling leaf of release_run_lock — prevents ALL_DONE cleanup from "
            "masking upstream failures"
        ),
    )


def init_run_context_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="init_run_context",
        argv=(
            _publish_python(config),
            "-m",
            "mlops.orchestration.preflight",
            "--check",
            "init-run-dir",
            "--run-dir",
            assert_safe_path_arg(config.run_dir, label="run_dir"),
        ),
        description="Create empty run directory if missing; refuse partial exclusive outputs",
    )


def validate_gold_command(config: PipelineConfig) -> TaskCommand:
    argv = [
        _publish_python(config),
        "-m",
        "mlops.orchestration.validate_run",
        "--stage",
        "gold",
        "--gold",
        assert_safe_path_arg(config.gold_path, label="gold"),
    ]
    if config.expected_gold_count is not None:
        argv.extend(["--expected-count", str(config.expected_gold_count)])
    return TaskCommand(
        task_id="validate_gold_interface",
        argv=tuple(argv),
        description=(
            "Validate Gold path presence / optional count "
            "(Spark-backed checks remain RUNTIME VALIDATION PENDING)"
        ),
        requires_spark=False,
    )


def validate_final_command(config: PipelineConfig) -> TaskCommand:
    return TaskCommand(
        task_id="validate_final_run",
        argv=(
            _publish_python(config),
            "-m",
            "mlops.orchestration.validate_run",
            "--stage",
            "final",
            "--run-dir",
            assert_safe_path_arg(config.run_dir, label="run_dir"),
            "--run-id",
            config.run_id,
            "--publication-mode",
            config.publication_mode,
            "--versioned-metrics",
            assert_safe_path_arg(
                config.versioned_metrics_report, label="versioned_metrics"
            ),
        ),
        description="Validate run artefacts and publication-mode status markers",
    )


def ensure_no_forbidden_demo(commands: Sequence[TaskCommand]) -> None:
    for command in commands:
        joined = " ".join(command.argv)
        if FORBIDDEN_DEMO_SCRIPT in joined or "09_lambda_demo" in joined:
            raise ValueError("Destructive demo script must not appear in the e2e plan")
        if "03_simulate" in joined or "04_bronze_stream" in joined:
            raise ValueError(
                "File-inbox stream path must not silently substitute for Kafka e2e"
            )
