"""Plan-only graph builder for smartcommerce_e2e (no task execution)."""

from __future__ import annotations

import argparse
import json
import sys
from dataclasses import asdict, dataclass, field
from typing import Iterable

from mlops.airflow.pipeline_config import (
    TARGET_AIRFLOW_API,
    PipelineConfig,
    PipelineConfigError,
    build_config,
)
from mlops.airflow.task_commands import (
    TaskCommand,
    analytics_forecast_command,
    analytics_kpis_command,
    bronze_batch_command,
    bronze_kafka_command,
    collect_metrics_command,
    ensure_no_forbidden_demo,
    gold_command,
    init_run_context_command,
    kafka_connector_check_command,
    kafka_services_check_command,
    pipeline_complete_command,
    preflight_command,
    publish_bi_command,
    publish_mlflow_command,
    publish_monitoring_command,
    release_run_lock_command,
    silver_command,
    validate_final_command,
    validate_gold_command,
)


@dataclass(frozen=True)
class PlannedTask:
    task_id: str
    command: TaskCommand
    upstream: tuple[str, ...] = ()
    optional: bool = False
    trigger_rule: str = "all_success"


@dataclass
class PipelinePlan:
    config: PipelineConfig
    tasks: list[PlannedTask] = field(default_factory=list)

    @property
    def task_ids(self) -> list[str]:
        return [task.task_id for task in self.tasks]

    def edges(self) -> list[tuple[str, str]]:
        edges: list[tuple[str, str]] = []
        for task in self.tasks:
            for parent in task.upstream:
                edges.append((parent, task.task_id))
        return edges

    def assert_acyclic(self) -> None:
        pending = {task.task_id: set(task.upstream) for task in self.tasks}
        known = set(pending)
        for task_id, parents in pending.items():
            unknown = parents - known
            if unknown:
                raise PipelineConfigError(
                    f"Unknown upstream {sorted(unknown)} for task {task_id}"
                )
        ready = [task_id for task_id, parents in pending.items() if not parents]
        seen: list[str] = []
        while ready:
            node = ready.pop()
            seen.append(node)
            for task_id, parents in pending.items():
                if node in parents:
                    parents.remove(node)
                    if not parents and task_id not in seen and task_id not in ready:
                        ready.append(task_id)
        if len(seen) != len(pending):
            raise PipelineConfigError("Pipeline graph contains a cycle")


def build_pipeline_plan(config: PipelineConfig) -> PipelinePlan:
    commands = {
        "preflight": preflight_command(config),
        "init_run_context": init_run_context_command(config),
        "bronze_batch": bronze_batch_command(config),
        "kafka_services_check": kafka_services_check_command(config),
        "kafka_connector_check": kafka_connector_check_command(config),
        "bronze_kafka": bronze_kafka_command(config),
        "silver": silver_command(config),
        "gold": gold_command(config),
        "validate_gold_interface": validate_gold_command(config),
        "analytics_kpis": analytics_kpis_command(config),
        "analytics_forecast": analytics_forecast_command(config),
        "collect_pipeline_metrics": collect_metrics_command(config),
        "publish_bi": publish_bi_command(config),
        "publish_mlflow": publish_mlflow_command(config),
        "publish_monitoring": publish_monitoring_command(config),
        "validate_final_run": validate_final_command(config),
        "release_run_lock": release_run_lock_command(config),
        "pipeline_complete": pipeline_complete_command(config),
    }
    ensure_no_forbidden_demo(commands.values())

    tasks: list[PlannedTask] = [
        PlannedTask("preflight", commands["preflight"]),
        PlannedTask(
            "init_run_context",
            commands["init_run_context"],
            upstream=("preflight",),
        ),
        PlannedTask(
            "bronze_batch",
            commands["bronze_batch"],
            upstream=("init_run_context",),
        ),
    ]

    if config.ingestion_mode == "kafka":
        tasks.extend(
            [
                PlannedTask(
                    "kafka_services_check",
                    commands["kafka_services_check"],
                    upstream=("init_run_context",),
                    optional=False,
                ),
                PlannedTask(
                    "kafka_connector_check",
                    commands["kafka_connector_check"],
                    upstream=("kafka_services_check",),
                ),
                PlannedTask(
                    "bronze_kafka",
                    commands["bronze_kafka"],
                    upstream=("kafka_connector_check",),
                ),
                PlannedTask(
                    "silver",
                    commands["silver"],
                    upstream=("bronze_batch", "bronze_kafka"),
                    trigger_rule="none_failed",
                ),
            ]
        )
    else:
        tasks.append(
            PlannedTask(
                "silver",
                commands["silver"],
                upstream=("bronze_batch",),
            )
        )

    tasks.extend(
        [
            PlannedTask("gold", commands["gold"], upstream=("silver",)),
            PlannedTask(
                "validate_gold_interface",
                commands["validate_gold_interface"],
                upstream=("gold",),
            ),
            PlannedTask(
                "analytics_kpis",
                commands["analytics_kpis"],
                upstream=("validate_gold_interface",),
            ),
            PlannedTask(
                "analytics_forecast",
                commands["analytics_forecast"],
                upstream=("validate_gold_interface",),
            ),
            PlannedTask(
                "collect_pipeline_metrics",
                commands["collect_pipeline_metrics"],
                upstream=("gold",),
            ),
            PlannedTask(
                "publish_bi",
                commands["publish_bi"],
                upstream=("analytics_kpis", "analytics_forecast"),
            ),
            PlannedTask(
                "publish_mlflow",
                commands["publish_mlflow"],
                upstream=("analytics_forecast",),
            ),
            PlannedTask(
                "publish_monitoring",
                commands["publish_monitoring"],
                upstream=("collect_pipeline_metrics",),
            ),
            PlannedTask(
                "validate_final_run",
                commands["validate_final_run"],
                upstream=("publish_bi", "publish_mlflow", "publish_monitoring"),
            ),
            PlannedTask(
                "release_run_lock",
                commands["release_run_lock"],
                upstream=("validate_final_run",),
                trigger_rule="all_done",
            ),
            PlannedTask(
                "pipeline_complete",
                commands["pipeline_complete"],
                upstream=("validate_final_run",),
                trigger_rule="all_success",
            ),
        ]
    )

    plan = PipelinePlan(config=config, tasks=tasks)
    plan.assert_acyclic()
    return plan


def required_services(config: PipelineConfig) -> list[str]:
    services = [
        "local Java 17",
        "SMARTCOMMERCE_SPARK_PYTHON or project .venv for Spark tasks",
        "SMARTCOMMERCE_PUBLISH_PYTHON for BI/MLflow/monitoring",
        "SMARTCOMMERCE_AIRFLOW_PYTHON for scheduler/API/DAG processor",
    ]
    if config.ingestion_mode == "kafka":
        services.extend(
            [
                "Kafka bootstrap " + config.kafka_bootstrap,
                "Kafka Connect " + config.kafka_connect_url,
                "JDBC connector smartcommerce-transactions-raw RUNNING (external activation)",
                "PostgreSQL outbox readable by Connect (Salma stack)",
            ]
        )
    if config.publication_mode == "live":
        services.extend(
            [
                "PostgreSQL 16 BI database",
                "psycopg v3 (proposed)",
                "MLflow tracking server + MLFLOW_TRACKING_URI",
                "external mlflow package (proposed)",
            ]
        )
    else:
        services.append("publication dry-run (no PostgreSQL/MLflow writes)")
    return services


def format_plan(plan: PipelinePlan) -> str:
    config = plan.config
    lines = [
        "PLAN ONLY — no pipeline task executed",
        f"dag_id=smartcommerce_e2e",
        f"target_airflow_api={TARGET_AIRFLOW_API}",
        f"ingestion_mode={config.ingestion_mode}",
        f"publication_mode={config.publication_mode}",
        f"execution_mode={config.execution_mode}",
        f"isolate_outputs={config.isolate_outputs}",
        f"run_id={config.run_id}",
        f"gold_path={config.gold_path}",
        f"bronze_batch={config.bronze_batch}",
        f"theoretical_run_dir={config.run_dir}",
        f"last_complete_date={config.last_complete_date.isoformat()}",
        f"expected_gold_count={config.expected_gold_count}",
        f"task_count={len(plan.tasks)}",
        "spark_jvm=not_started",
        "network=not_opened",
        "run_directory_created=no",
        f"versioned_metrics_untouched={config.versioned_metrics_report}",
        "note_historical_not_full_lambda="
        + str(config.ingestion_mode == "historical"),
        "note_silver_would_reconcile_stream_if_present=yes",
        "note_historical_preflight_fails_if_bronze_stream_delta_exists=yes",
        "retries=0 (exclusive analytics/ml outputs)",
        "max_active_tasks=1 (single Spark app)",
        "services_required=" + json.dumps(required_services(config)),
        "dependencies=",
    ]
    for left, right in plan.edges():
        lines.append(f"  {left} -> {right}")
    for task in plan.tasks:
        cmd = task.command
        lines.append("---")
        lines.append(f"task_id={task.task_id}")
        lines.append(f"upstream={list(task.upstream)}")
        lines.append(f"trigger_rule={task.trigger_rule}")
        lines.append(f"description={cmd.description}")
        lines.append(f"requires_spark={cmd.requires_spark}")
        lines.append(f"requires_kafka={cmd.requires_kafka}")
        lines.append(f"requires_network={cmd.requires_network}")
        lines.append(f"publication={cmd.publication}")
        lines.append(f"argv={cmd.as_list()}")
        lines.append(f"shell={cmd.shell_joined()}")
    missing = []
    if config.publication_mode == "live":
        missing.extend(
            [
                "SMARTCOMMERCE_BI_DB_NAME/USER/PASSWORD",
                "MLFLOW_TRACKING_URI",
                "psycopg",
                "mlflow package",
            ]
        )
    if config.ingestion_mode == "kafka":
        missing.append("Kafka Connect connector RUNNING (external)")
    lines.append("prerequisites_pending=" + json.dumps(missing))
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("historical", "kafka"), required=True)
    parser.add_argument(
        "--publication-mode", choices=("dry-run", "live"), required=True
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--last-complete-date", default="2011-12-08")
    parser.add_argument("--kafka-bootstrap", default="localhost:9092")
    parser.add_argument("--kafka-topic", default="smartcommerce.transactions.raw")
    parser.add_argument("--kafka-connect-url", default="http://localhost:8083")
    parser.add_argument(
        "--experiment-name", default="smartcommerce-sales-forecast"
    )
    parser.add_argument("--expected-gold-count", type=int)
    args = parser.parse_args(argv)

    try:
        # For kafka mode, do not auto-apply historical expected count.
        apply_hist = args.mode == "historical" and args.expected_gold_count is None
        config = build_config(
            ingestion_mode=args.mode,
            publication_mode=args.publication_mode,
            run_id=args.run_id,
            last_complete_date=args.last_complete_date,
            kafka_bootstrap=args.kafka_bootstrap,
            kafka_topic=args.kafka_topic,
            kafka_connect_url=args.kafka_connect_url,
            experiment_name=args.experiment_name,
            expected_gold_count=args.expected_gold_count,
            apply_historical_expected_count=apply_hist,
        )
        if args.mode == "kafka" and args.expected_gold_count is None:
            # rebuild without historical default
            config = build_config(
                ingestion_mode=args.mode,
                publication_mode=args.publication_mode,
                run_id=args.run_id,
                last_complete_date=args.last_complete_date,
                kafka_bootstrap=args.kafka_bootstrap,
                kafka_topic=args.kafka_topic,
                kafka_connect_url=args.kafka_connect_url,
                experiment_name=args.experiment_name,
                expected_gold_count=None,
                apply_historical_expected_count=False,
            )
        plan = build_pipeline_plan(config)
        print(format_plan(plan))
        return 0
    except (PipelineConfigError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
