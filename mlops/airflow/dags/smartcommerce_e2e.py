"""SmartCommerce end-to-end Airflow DAG (Amal).

Status: IMPLEMENTED — DAG PARSING PENDING / RUNTIME VALIDATION PENDING

Import is side-effect free aside from optional Airflow class registration.
No Variable lookup, no network, no Spark at parse time.

Target API family: Airflow 2.7.x / 2.8.x (schedule=None, Params, BranchPythonOperator,
BashOperator). Local image apache/airflow:2.7.1 is NOT a validated deploy pin.

Salma's proposed DAG under data_engineering/ops/airflow/ is not modified.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from airflow import DAG
    from airflow.models.param import Param
    from airflow.operators.bash import BashOperator
    from airflow.operators.empty import EmptyOperator
    from airflow.operators.python import BranchPythonOperator
    from airflow.utils.trigger_rule import TriggerRule

    AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover
    AIRFLOW_AVAILABLE = False
    DAG = None  # type: ignore[misc, assignment]


DAG_ID = "smartcommerce_e2e"
_REPO_ROOT = Path(__file__).resolve().parents[3]


def _choose_ingestion_branch(**context) -> str:
    mode = context["params"].get("ingestion_mode", "historical")
    if mode == "kafka":
        return "kafka_services_check"
    return "historical_ingest_continue"


def _bash(task_id: str, body: str, *, trigger_rule: str | None = None) -> "BashOperator":
    prefix = (
        "set -euo pipefail; "
        'cd "${SMARTCOMMERCE_ROOT}"; '
        'if [ -z "${JAVA_HOME:-}" ]; then '
        'echo "JAVA_HOME must be set on the Airflow worker" >&2; exit 2; fi; '
        "source scripts/env.sh; "
    )
    kwargs = {
        "task_id": task_id,
        "bash_command": prefix + body,
        "execution_timeout": timedelta(hours=2),
        "retries": 0,
    }
    if trigger_rule is not None:
        kwargs["trigger_rule"] = trigger_rule
    return BashOperator(**kwargs)


if AIRFLOW_AVAILABLE:
    with DAG(
        dag_id=DAG_ID,
        description=(
            "SmartCommerce e2e: Bronze→Silver→Gold→Analytics/ML→BI/MLflow/Monitoring"
        ),
        start_date=datetime(2026, 12, 9, tzinfo=timezone.utc),
        schedule=None,
        catchup=False,
        max_active_runs=1,
        max_active_tasks=1,
        tags=["smartcommerce", "mlops", "lambda"],
        default_args={
            "owner": "amal",
            "retries": 0,
            "retry_delay": timedelta(minutes=5),
        },
        params={
            "ingestion_mode": Param(
                "historical",
                enum=["historical", "kafka"],
            ),
            "publication_mode": Param(
                "dry-run",
                enum=["dry-run", "live"],
            ),
            "last_complete_date": Param("2011-12-08", type="string"),
            "business_run_id": Param("", type=["null", "string"]),
            "kafka_bootstrap": Param("localhost:9092", type="string"),
            "kafka_topic": Param("smartcommerce.transactions.raw", type="string"),
            "kafka_connect_url": Param("http://localhost:8083", type="string"),
            "experiment_name": Param("smartcommerce-sales-forecast", type="string"),
        },
    ) as dag:
        run_id_expr = (
            "{{ params.business_run_id if params.business_run_id "
            "else dag_run.run_id | replace(':', '-') | replace('+', '-') "
            "| replace(' ', '_') }}"
        )
        common_env = (
            f'export SMARTCOMMERCE_ROOT="{_REPO_ROOT}"; '
            f'export SC_RUN_ID="{run_id_expr}"; '
            'export SC_INGESTION_MODE="{{ params.ingestion_mode }}"; '
            'export SC_PUBLICATION_MODE="{{ params.publication_mode }}"; '
            'export SC_LAST_COMPLETE_DATE="{{ params.last_complete_date }}"; '
            'export SC_KAFKA_BOOTSTRAP="{{ params.kafka_bootstrap }}"; '
            'export SC_KAFKA_TOPIC="{{ params.kafka_topic }}"; '
            'export SC_CONNECT_URL="{{ params.kafka_connect_url }}"; '
            'export SC_EXPERIMENT_NAME="{{ params.experiment_name }}"; '
        )

        def py_cmd(module_args: str) -> str:
            return common_env + f'"$PYSPARK_PYTHON" {module_args}'

        preflight = _bash(
            "preflight",
            py_cmd(
                "-m mlops.orchestration.preflight --check pipeline "
                '--ingestion-mode "$SC_INGESTION_MODE" '
                '--publication-mode "$SC_PUBLICATION_MODE" '
                '--run-id "$SC_RUN_ID"'
            ),
        )
        init_ctx = _bash(
            "init_run_context",
            py_cmd(
                "-m mlops.orchestration.preflight --check init-run-dir "
                '--run-dir "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID"'
            ),
        )
        branch = BranchPythonOperator(
            task_id="select_ingestion_branch",
            python_callable=_choose_ingestion_branch,
        )
        historical_continue = EmptyOperator(task_id="historical_ingest_continue")
        bronze_batch = _bash("bronze_batch", common_env + "scripts/02_bronze_batch.sh")
        kafka_services = _bash(
            "kafka_services_check",
            py_cmd(
                "-m mlops.orchestration.preflight --check kafka-services "
                '--bootstrap "$SC_KAFKA_BOOTSTRAP" --connect-url "$SC_CONNECT_URL"'
            ),
        )
        kafka_connector = _bash(
            "kafka_connector_check",
            py_cmd(
                "-m mlops.orchestration.preflight --check kafka-connector "
                '--connect-url "$SC_CONNECT_URL" '
                "--connector-name smartcommerce-transactions-raw"
            ),
        )
        bronze_kafka = _bash(
            "bronze_kafka",
            py_cmd(
                "-m data_engineering.streaming.ingest_kafka "
                '--bootstrap "$SC_KAFKA_BOOTSTRAP" --topic "$SC_KAFKA_TOPIC"'
            ),
        )
        # NONE_FAILED: skipped Kafka tasks (historical) are ignored; in kafka mode
        # both bronze_batch and bronze_kafka must succeed.
        ingest_join = EmptyOperator(
            task_id="ingest_join",
            trigger_rule=TriggerRule.NONE_FAILED,
        )
        silver = _bash("silver", common_env + "scripts/05_silver.sh")
        gold = _bash("gold", common_env + "scripts/06_gold.sh")
        validate_gold = _bash(
            "validate_gold_interface",
            py_cmd(
                "-m mlops.orchestration.validate_run --stage gold "
                '--gold "$SMARTCOMMERCE_ROOT/data/delta/gold/fact_order_line"'
            ),
        )
        analytics_kpis = _bash(
            "analytics_kpis",
            py_cmd(
                "-m analytics_ml.kpis "
                '--gold "$SMARTCOMMERCE_ROOT/data/delta/gold/fact_order_line" '
                '--cube-output "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID/cube"'
            ),
        )
        analytics_forecast = _bash(
            "analytics_forecast",
            py_cmd(
                "-m analytics_ml.forecast "
                '--gold "$SMARTCOMMERCE_ROOT/data/delta/gold/fact_order_line" '
                '--last-complete-date "$SC_LAST_COMPLETE_DATE" '
                '--output "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID/ml"'
            ),
        )
        collect_metrics = _bash(
            "collect_pipeline_metrics",
            py_cmd(
                "-m data_engineering.ops.publish_metrics "
                '--output "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID/pipeline_metrics.json"'
            ),
        )
        publish_bi = _bash(
            "publish_bi",
            py_cmd(
                "-m mlops.bi.publish_to_postgres "
                '--run-dir "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID" '
                '--run-id "$SC_RUN_ID" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
        )
        publish_mlflow = _bash(
            "publish_mlflow",
            py_cmd(
                "-m mlops.mlflow.track_experiment "
                '--run-dir "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID" '
                '--run-id "$SC_RUN_ID" '
                '--experiment-name "$SC_EXPERIMENT_NAME" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
        )
        publish_monitoring = _bash(
            "publish_monitoring",
            py_cmd(
                "-m mlops.monitoring.publish_metrics "
                '--input "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID/pipeline_metrics.json" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
        )
        validate_final = _bash(
            "validate_final_run",
            py_cmd(
                "-m mlops.orchestration.validate_run --stage final "
                '--run-dir "$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID" '
                '--run-id "$SC_RUN_ID" '
                '--publication-mode "$SC_PUBLICATION_MODE" '
                '--versioned-metrics "$SMARTCOMMERCE_ROOT/reports/ops/pipeline_metrics.json"'
            ),
        )

        preflight >> init_ctx
        init_ctx >> branch
        init_ctx >> bronze_batch
        branch >> historical_continue >> ingest_join
        branch >> kafka_services >> kafka_connector >> bronze_kafka >> ingest_join
        bronze_batch >> ingest_join
        ingest_join >> silver >> gold >> validate_gold
        validate_gold >> analytics_kpis
        validate_gold >> analytics_forecast
        gold >> collect_metrics
        analytics_kpis >> publish_bi
        analytics_forecast >> publish_bi
        analytics_forecast >> publish_mlflow
        collect_metrics >> publish_monitoring
        [publish_bi, publish_mlflow, publish_monitoring] >> validate_final
else:
    dag = None
