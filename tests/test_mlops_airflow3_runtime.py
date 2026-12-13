"""Airflow 3 + three-interpreter + isolation regressions (no live scheduler)."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from mlops.airflow.pipeline_config import PipelineConfigError, build_config
from mlops.airflow.pipeline_plan import build_pipeline_plan
from mlops.airflow.task_commands import (
    bronze_batch_command,
    collect_metrics_command,
    gold_command,
    publish_bi_command,
    silver_command,
)
from mlops.orchestration.compose_env import parse_compose_env
from mlops.orchestration.replay_artefacts import ReplayError, replay_into_run_dir
from mlops.orchestration.runtime_python import (
    resolve_airflow_python,
    resolve_publish_python,
    resolve_spark_python,
)

ROOT = Path(__file__).resolve().parents[1]
DAG = ROOT / "mlops" / "airflow" / "dags" / "smartcommerce_e2e.py"


def _cfg(**kwargs):
    defaults = dict(
        ingestion_mode="historical",
        publication_mode="dry-run",
        run_id="amal-airflow-3-20",
        last_complete_date="2011-12-08",
        project_root_path=ROOT,
    )
    defaults.update(kwargs)
    return build_config(**defaults)


def test_isolated_paths_do_not_target_historical_delta() -> None:
    cfg = _cfg()
    assert cfg.isolate_outputs is True
    historical = {
        ROOT / "data" / "delta" / "bronze" / "retail_batch",
        ROOT / "data" / "delta" / "silver" / "retail_lines",
        ROOT / "data" / "delta" / "gold" / "fact_order_line",
    }
    assert cfg.bronze_batch not in historical
    assert cfg.silver_path not in historical
    assert cfg.gold_path not in historical
    assert "airflow_runs" in cfg.gold_path.parts
    assert cfg.run_id in cfg.gold_path.parts
    assert "amal_run_5hSVrqrl" not in str(cfg.run_dir)


def test_dag_kafka_ingest_uses_local_jar_wrapper() -> None:
    text = DAG.read_text(encoding="utf-8")
    assert "mlops.orchestration.run_ingest_kafka_local" in text
    assert 'SC_DELTA/bronze/retail_stream' in text
    assert "checkpoints/retail_kafka" in text
    wrapper = (
        ROOT / "mlops" / "orchestration" / "run_ingest_kafka_local.py"
    ).read_text(encoding="utf-8")
    assert "extra_packages=None" in wrapper
    assert "ingest_kafka" in wrapper
    assert "smartcommerce-spark-jars" in wrapper


def test_local_kafka_wrapper_requires_cached_jars(tmp_path: Path) -> None:
    from mlops.orchestration.run_ingest_kafka_local import jar_list

    with pytest.raises(RuntimeError, match="No Spark Kafka jars"):
        jar_list(tmp_path)


def test_plan_commands_pass_isolated_cli_flags() -> None:
    cfg = _cfg()
    bronze = bronze_batch_command(cfg)
    silver = silver_command(cfg)
    gold = gold_command(cfg)
    metrics = collect_metrics_command(cfg)
    assert "--target" in bronze.argv
    assert str(cfg.bronze_batch) in bronze.argv
    assert "--staging" in bronze.argv
    assert "--batch" in silver.argv
    assert "--gx-report" in silver.argv
    assert str(cfg.gx_report_path) in silver.argv
    assert "--gold" in gold.argv
    assert str(cfg.gold_path) in gold.argv
    assert "mlops.orchestration.collect_run_metrics" in metrics.argv
    assert str(cfg.metrics_path) in metrics.argv
    assert str(cfg.versioned_metrics_report) not in metrics.argv


def test_publish_commands_use_distinct_interpreter_when_configured(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    spark = tmp_path / "spark-python"
    publish = tmp_path / "publish-python"
    spark.write_text("#!/bin/sh\n", encoding="utf-8")
    publish.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setenv("SMARTCOMMERCE_SPARK_PYTHON", str(spark))
    monkeypatch.setenv("SMARTCOMMERCE_PUBLISH_PYTHON", str(publish))
    cfg = _cfg()
    assert bronze_batch_command(cfg).argv[0] == str(spark)
    assert publish_bi_command(cfg).argv[0] == str(publish)


def test_three_resolvers_are_independent(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    spark = tmp_path / "spark"
    publish = tmp_path / "publish"
    airflow = tmp_path / "airflow"
    for path in (spark, publish, airflow):
        path.write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setenv("SMARTCOMMERCE_SPARK_PYTHON", str(spark))
    monkeypatch.setenv("SMARTCOMMERCE_PUBLISH_PYTHON", str(publish))
    monkeypatch.setenv("SMARTCOMMERCE_AIRFLOW_PYTHON", str(airflow))
    assert resolve_spark_python(ROOT) == spark
    assert resolve_publish_python(ROOT) == publish
    assert resolve_airflow_python() == airflow


def test_dag_airflow3_imports_and_three_interpreters() -> None:
    source = DAG.read_text(encoding="utf-8")
    compile(source, str(DAG), "exec")
    ast.parse(source)
    assert "from airflow.sdk import DAG, Param" in source
    assert "airflow.providers.standard.operators.bash" in source
    assert "SMARTCOMMERCE_SPARK_PYTHON" in source
    assert "SMARTCOMMERCE_PUBLISH_PYTHON" in source
    assert "BranchPythonOperator" in source
    assert "execution_mode" in source
    assert "replay_historical_artefacts" in source
    assert "--target" in source
    assert "data/delta/gold/fact_order_line" not in source
    assert "release_lock >> pipeline_complete" not in source
    assert "validate_final >> pipeline_complete" in source
    assert "validate_final >> release_lock" in source
    assert 'task_id="execution_join"' in source
    assert "TriggerRule.NONE_FAILED" in source
    assert "analytics_kpis >> execution_join" in source
    assert "replay_copy >> execution_join" in source


def test_airflow3_leaf_success_requires_pipeline_complete_not_skipped() -> None:
    """Airflow 3 DagRun success uses leaf states; skipped counts as success."""

    def dag_run_success(leaf_states: dict[str, str]) -> bool:
        return all(state in {"success", "skipped"} for state in leaf_states.values())

    masked = {
        "restore_bi_ui": "success",
        "release_run_lock": "success",
        "pipeline_complete": "skipped",
    }
    assert dag_run_success(masked) is True

    failed_gate = {
        "restore_bi_ui": "success",
        "release_run_lock": "success",
        "pipeline_complete": "upstream_failed",
    }
    assert dag_run_success(failed_gate) is False


def test_plan_historical_still_reaches_terminal_leaves() -> None:
    plan = build_pipeline_plan(_cfg())
    edges = set(plan.edges())
    assert ("validate_final_run", "pipeline_complete") in edges
    assert ("validate_final_run", "release_run_lock") in edges
    assert ("release_run_lock", "pipeline_complete") not in edges


def test_replay_refuses_historical_destination(tmp_path: Path) -> None:
    source = ROOT / "data" / "tmp" / "amal_run_5hSVrqrl"
    if not source.is_dir():
        pytest.skip("historical artefacts absent")
    with pytest.raises((ReplayError, PipelineConfigError)):
        replay_into_run_dir(
            run_id="amal_run_5hSVrqrl",
            run_dir=tmp_path / "out",
            source_dir=source,
            metrics_source=ROOT / "reports" / "ops" / "pipeline_metrics.json",
        )
    with pytest.raises(ReplayError, match="destination must differ"):
        replay_into_run_dir(
            run_id="amal-replay-safe",
            run_dir=source,
            source_dir=source,
            metrics_source=ROOT / "reports" / "ops" / "pipeline_metrics.json",
        )


def test_compose_env_parser_strips_quotes(tmp_path: Path) -> None:
    path = tmp_path / "sample.env"
    path.write_text('FOO="bar baz"\nBAR=plain\n# comment\n', encoding="utf-8")
    parsed = parse_compose_env(path)
    assert parsed["FOO"] == "bar baz"
    assert parsed["BAR"] == "plain"


def test_streaming_stat_panels_reduce_numeric_measured_values() -> None:
    import json

    dash = json.loads(
        (
            ROOT
            / "mlops"
            / "monitoring"
            / "grafana"
            / "dashboards"
            / "streaming_operations.json"
        ).read_text(encoding="utf-8")
    )
    by_title = {panel["title"]: panel for panel in dash["panels"]}
    connect_sql = by_title["Connect HTTP reachable"]["targets"][0]["rawSql"]
    kafka_sql = by_title["Kafka TCP reachable"]["targets"][0]["rawSql"]
    state_sql = by_title["Connector state"]["targets"][0]["rawSql"]
    obs_sql = by_title["Last observation time"]["targets"][0]["rawSql"]
    assert "WHEN connect_reachable IS TRUE THEN 1" in connect_sql
    assert "WHEN connect_reachable IS FALSE THEN 0" in connect_sql
    assert "ELSE NULL" in connect_sql
    assert "WHEN kafka_tcp_reachable IS TRUE THEN 1" in kafka_sql
    assert "WHEN kafka_tcp_reachable IS FALSE THEN 0" in kafka_sql
    assert "connector_state = 'RUNNING' THEN 1" in state_sql
    assert "EXTRACT(EPOCH FROM observed_at)" in obs_sql
    for title in (
        "Connect HTTP reachable",
        "Connector state",
        "Kafka TCP reachable",
        "Last observation time",
    ):
        panel = by_title[title]
        assert panel["options"]["reduceOptions"]["fields"] == "value"
        assert panel["fieldConfig"]["defaults"]["noValue"] == "No data"
    assert by_title["Connect HTTP reachable"]["fieldConfig"]["defaults"]["mappings"][0][
        "options"
    ]["1"]["text"] == "Yes / UP"
    assert by_title["Connector state"]["fieldConfig"]["defaults"]["mappings"][0][
        "options"
    ]["1"]["text"] == "RUNNING"
    assert by_title["Last observation time"]["fieldConfig"]["defaults"]["unit"] == (
        "dateTimeAsIso"
    )
    # Uninstrumented metrics stay selectable as raw NULL columns.
    protocol_sql = by_title["Kafka protocol healthy"]["targets"][0]["rawSql"]
    lag_sql = by_title["Consumer lag"]["targets"][0]["rawSql"]
    ingest_sql = by_title["Last Kafka ingestion at"]["targets"][0]["rawSql"]
    assert "kafka_protocol_healthy AS value" in protocol_sql
    assert "consumer_lag AS value" in lag_sql
    assert "last_ingestion_at AS value" in ingest_sql


def test_streaming_dashboard_no_data_is_neutral() -> None:
    import json

    dash = json.loads(
        (
            ROOT
            / "mlops"
            / "monitoring"
            / "grafana"
            / "dashboards"
            / "streaming_operations.json"
        ).read_text(encoding="utf-8")
    )
    for panel in dash["panels"]:
        if panel.get("type") != "stat":
            continue
        steps = panel["fieldConfig"]["defaults"]["thresholds"]["steps"]
        assert steps[0]["color"] in {"gray", "text", "#808080"}
        assert panel["fieldConfig"]["defaults"].get("noValue") == "No data"
