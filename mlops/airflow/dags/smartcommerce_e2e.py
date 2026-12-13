"""SmartCommerce end-to-end Airflow DAG (Amal).

Target: Airflow 3.4.1 hybrid WSL (API server + scheduler + DAG processor).
Imports prefer ``airflow.sdk`` and standard providers, with Airflow 2 fallbacks
so unit tests can still parse the file when Airflow is absent.

Import is side-effect free aside from optional Airflow class registration.
No Variable lookup, no network, no Spark at parse time.

Three interpreters (configured, never hardcoded to a username):
- Airflow venv: scheduler / API / this DAG
- Spark venv: Bronze/Silver/Gold/Analytics/metrics
- Publish venv: preflight, BI, MLflow, monitoring, validation

Isolated execution writes Delta under ``data/tmp/airflow_runs/<run_id>/delta``.
Historical lake tables are not rewritten.

Salma's proposed DAG under data_engineering/ops/airflow/ is not modified.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from airflow.sdk import DAG, Param
    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.providers.standard.operators.empty import EmptyOperator
    from airflow.providers.standard.operators.python import BranchPythonOperator
    from airflow.task.trigger_rule import TriggerRule

    AIRFLOW_AVAILABLE = True
except ImportError:  # pragma: no cover
    try:
        from airflow import DAG
        from airflow.models.param import Param
        from airflow.operators.bash import BashOperator
        from airflow.operators.empty import EmptyOperator
        from airflow.operators.python import BranchPythonOperator
        from airflow.utils.trigger_rule import TriggerRule

        AIRFLOW_AVAILABLE = True
    except ImportError:
        AIRFLOW_AVAILABLE = False
        DAG = None  # type: ignore[misc, assignment]


DAG_ID = "smartcommerce_e2e"
_REPO_ROOT = Path(__file__).resolve().parents[3]


def _choose_execution_mode(**context) -> str:
    mode = context["params"].get("execution_mode", "isolated")
    if mode == "replay":
        return "replay_historical_artefacts"
    return "isolated_pipeline_continue"


def _choose_ingestion_branch(**context) -> str:
    mode = context["params"].get("ingestion_mode", "historical")
    if mode == "kafka":
        return "kafka_services_check"
    return "historical_ingest_continue"


def _bash(task_id: str, body: str, *, trigger_rule: str | None = None) -> "BashOperator":
    # FIX-01: use Amal runtime_python.sh — never source scripts/env.sh here so we do
    # not force $ROOT/.venv, and never create a .venv symlink on the bind mount.
    prefix = (
        "set -euo pipefail; "
        'cd "${SMARTCOMMERCE_ROOT}"; '
        "source mlops/infrastructure/scripts/runtime_python.sh; "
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
            "execution_mode": Param(
                "isolated",
                enum=["isolated", "replay"],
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
            'export SC_EXECUTION_MODE="{{ params.execution_mode }}"; '
            'export SC_LAST_COMPLETE_DATE="{{ params.last_complete_date }}"; '
            'export SC_KAFKA_BOOTSTRAP="{{ params.kafka_bootstrap }}"; '
            'export SC_KAFKA_TOPIC="{{ params.kafka_topic }}"; '
            'export SC_CONNECT_URL="{{ params.kafka_connect_url }}"; '
            'export SC_EXPERIMENT_NAME="{{ params.experiment_name }}"; '
            'export SC_RUN_ROOT="$SMARTCOMMERCE_ROOT/data/tmp/airflow_runs/$SC_RUN_ID"; '
            'export SC_DELTA="$SC_RUN_ROOT/delta"; '
        )

        def spark_cmd(module_args: str) -> str:
            return common_env + f'"$SMARTCOMMERCE_SPARK_PYTHON" {module_args}'

        def publish_cmd(module_args: str) -> str:
            return common_env + f'"$SMARTCOMMERCE_PUBLISH_PYTHON" {module_args}'

        preflight = _bash(
            "preflight",
            publish_cmd(
                "-m mlops.orchestration.preflight --check pipeline "
                '--ingestion-mode "$SC_INGESTION_MODE" '
                '--publication-mode "$SC_PUBLICATION_MODE" '
                '--run-id "$SC_RUN_ID" '
                '--bronze-stream "$SC_DELTA/bronze/retail_stream" '
                "--acquire-lock --persist-lock"
            ),
        )
        init_ctx = _bash(
            "init_run_context",
            publish_cmd(
                "-m mlops.orchestration.preflight --check init-run-dir "
                '--run-dir "$SC_RUN_ROOT"'
            ),
        )
        select_execution = BranchPythonOperator(
            task_id="select_execution_mode",
            python_callable=_choose_execution_mode,
        )
        isolated_continue = EmptyOperator(task_id="isolated_pipeline_continue")
        replay_copy = _bash(
            "replay_historical_artefacts",
            publish_cmd(
                "-m mlops.orchestration.replay_artefacts "
                '--run-id "$SC_RUN_ID" '
                '--run-dir "$SC_RUN_ROOT" '
                '--source-dir "$SMARTCOMMERCE_ROOT/data/tmp/amal_run_5hSVrqrl" '
                '--metrics-source "$SMARTCOMMERCE_ROOT/reports/ops/pipeline_metrics.json"'
            ),
        )
        prepare_capacity = _bash(
            "prepare_spark_capacity",
            publish_cmd(
                "-m mlops.orchestration.service_lifecycle "
                "--action prepare-spark-capacity"
            ),
        )
        branch = BranchPythonOperator(
            task_id="select_ingestion_branch",
            python_callable=_choose_ingestion_branch,
        )
        historical_continue = EmptyOperator(task_id="historical_ingest_continue")
        bronze_batch = _bash(
            "bronze_batch",
            spark_cmd(
                "-m data_engineering.bronze.ingest_batch "
                '--data "$SMARTCOMMERCE_ROOT/data/raw/online_retail_II.xlsx" '
                '--staging "$SC_RUN_ROOT/staging/online_retail.parquet" '
                '--target "$SC_DELTA/bronze/retail_batch"'
            ),
        )
        kafka_services = _bash(
            "kafka_services_check",
            publish_cmd(
                "-m mlops.orchestration.preflight --check kafka-services "
                '--bootstrap "$SC_KAFKA_BOOTSTRAP" --connect-url "$SC_CONNECT_URL"'
            ),
        )
        kafka_connector = _bash(
            "kafka_connector_check",
            publish_cmd(
                "-m mlops.orchestration.preflight --check kafka-connector "
                '--connect-url "$SC_CONNECT_URL" '
                "--connector-name smartcommerce-transactions-raw"
            ),
        )
        bronze_kafka = _bash(
            "bronze_kafka",
            spark_cmd(
                "-m mlops.orchestration.run_ingest_kafka_local "
                '--bootstrap "$SC_KAFKA_BOOTSTRAP" --topic "$SC_KAFKA_TOPIC" '
                '--target "$SC_DELTA/bronze/retail_stream" '
                '--checkpoint "$SC_RUN_ROOT/checkpoints/retail_kafka"'
            ),
        )
        ingest_join = EmptyOperator(
            task_id="ingest_join",
            trigger_rule=TriggerRule.NONE_FAILED,
        )
        silver = _bash(
            "silver",
            spark_cmd(
                "-m data_engineering.silver.build_silver "
                '--batch "$SC_DELTA/bronze/retail_batch" '
                '--stream "$SC_DELTA/bronze/retail_stream" '
                '--silver "$SC_DELTA/silver/retail_lines" '
                '--quarantine "$SC_DELTA/silver/retail_quarantine" '
                '--gx-report "$SC_RUN_ROOT/gx_silver_entry.json"'
            ),
        )
        gold = _bash(
            "gold",
            spark_cmd(
                "-m data_engineering.gold.build_gold "
                '--silver "$SC_DELTA/silver/retail_lines" '
                '--gold "$SC_DELTA/gold/fact_order_line"'
            ),
        )
        validate_gold = _bash(
            "validate_gold_interface",
            publish_cmd(
                "-m mlops.orchestration.validate_run --stage gold "
                '--gold "$SC_DELTA/gold/fact_order_line" '
                '$( [ "$SC_INGESTION_MODE" = "historical" ] && echo --expected-count 1067371 || true )'
            ),
        )
        analytics_kpis = _bash(
            "analytics_kpis",
            spark_cmd(
                "-m analytics_ml.kpis "
                '--gold "$SC_DELTA/gold/fact_order_line" '
                '--cube-output "$SC_RUN_ROOT/cube" '
                '$( [ "$SC_INGESTION_MODE" = "historical" ] && echo --expected-count 1067371 || true )'
            ),
        )
        analytics_forecast = _bash(
            "analytics_forecast",
            spark_cmd(
                "-m analytics_ml.forecast "
                '--gold "$SC_DELTA/gold/fact_order_line" '
                '--last-complete-date "$SC_LAST_COMPLETE_DATE" '
                '--output "$SC_RUN_ROOT/ml"'
            ),
        )
        collect_metrics = _bash(
            "collect_pipeline_metrics",
            spark_cmd(
                "-m mlops.orchestration.collect_run_metrics "
                '--output "$SC_RUN_ROOT/pipeline_metrics.json" '
                '--bronze-batch "$SC_DELTA/bronze/retail_batch" '
                '--bronze-stream "$SC_DELTA/bronze/retail_stream" '
                '--silver "$SC_DELTA/silver/retail_lines" '
                '--quarantine "$SC_DELTA/silver/retail_quarantine" '
                '--gold "$SC_DELTA/gold/fact_order_line"'
            ),
        )
        # Join skipped replay/isolated branches before publication. Airflow 3
        # evaluates DAG-run success from leaf states; a skipped success-gate
        # after an ALL_SUCCESS cascade would mask a failed Spark task.
        execution_join = EmptyOperator(
            task_id="execution_join",
            trigger_rule=TriggerRule.NONE_FAILED,
        )
        ensure_mlflow = _bash(
            "ensure_mlflow_for_publish",
            publish_cmd(
                "-m mlops.orchestration.service_lifecycle "
                '--action ensure-mlflow --publication-mode "$SC_PUBLICATION_MODE"'
            ),
            trigger_rule=TriggerRule.NONE_FAILED,
        )
        publish_bi = _bash(
            "publish_bi",
            publish_cmd(
                "-m mlops.bi.publish_to_postgres "
                '--run-dir "$SC_RUN_ROOT" '
                '--run-id "$SC_RUN_ID" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        publish_mlflow = _bash(
            "publish_mlflow",
            publish_cmd(
                "-m mlops.mlflow.track_experiment "
                '--run-dir "$SC_RUN_ROOT" '
                '--run-id "$SC_RUN_ID" '
                '--experiment-name "$SC_EXPERIMENT_NAME" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        publish_monitoring = _bash(
            "publish_monitoring",
            publish_cmd(
                "-m mlops.monitoring.publish_metrics "
                '--input "$SC_RUN_ROOT/pipeline_metrics.json" '
                '$( [ "$SC_PUBLICATION_MODE" = "dry-run" ] && echo --dry-run || true )'
            ),
            trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
        )
        validate_final = _bash(
            "validate_final_run",
            publish_cmd(
                "-m mlops.orchestration.validate_run --stage final "
                '--run-dir "$SC_RUN_ROOT" '
                '--run-id "$SC_RUN_ID" '
                '--publication-mode "$SC_PUBLICATION_MODE" '
                '--versioned-metrics "$SMARTCOMMERCE_ROOT/reports/ops/pipeline_metrics.json"'
            ),
            trigger_rule=TriggerRule.NONE_FAILED,
        )
        restore_ui = _bash(
            "restore_bi_ui",
            publish_cmd(
                "-m mlops.orchestration.service_lifecycle --action restore-superset"
            ),
            trigger_rule=TriggerRule.ALL_DONE,
        )
        # FIX-02 / 3.15.A: cleanup must run after failures, but MUST NOT be the sole leaf.
        # Keep two terminal siblings: release_run_lock (ALL_DONE) + pipeline_complete (ALL_SUCCESS).
        release_lock = _bash(
            "release_run_lock",
            publish_cmd(
                "-m mlops.orchestration.preflight --check release-lock "
                '--run-id "$SC_RUN_ID"'
            ),
            trigger_rule=TriggerRule.ALL_DONE,
        )
        pipeline_complete = EmptyOperator(
            task_id="pipeline_complete",
            trigger_rule=TriggerRule.ALL_SUCCESS,
        )

        preflight >> init_ctx >> select_execution
        select_execution >> isolated_continue
        select_execution >> replay_copy
        isolated_continue >> prepare_capacity
        prepare_capacity >> bronze_batch
        prepare_capacity >> branch
        branch >> historical_continue >> ingest_join
        branch >> kafka_services >> kafka_connector >> bronze_kafka >> ingest_join
        bronze_batch >> ingest_join
        ingest_join >> silver >> gold >> validate_gold
        validate_gold >> analytics_kpis
        validate_gold >> analytics_forecast
        gold >> collect_metrics
        analytics_kpis >> execution_join
        analytics_forecast >> execution_join
        collect_metrics >> execution_join
        replay_copy >> execution_join
        execution_join >> ensure_mlflow
        execution_join >> publish_bi
        execution_join >> publish_monitoring
        analytics_kpis >> publish_bi
        analytics_forecast >> publish_bi
        replay_copy >> publish_bi
        ensure_mlflow >> publish_mlflow
        collect_metrics >> publish_monitoring
        replay_copy >> publish_monitoring
        [publish_bi, publish_mlflow, publish_monitoring] >> validate_final
        validate_final >> restore_ui
        # Both remain terminal leaves (no release_run_lock >> pipeline_complete edge).
        validate_final >> release_lock
        validate_final >> pipeline_complete
else:
    dag = None
