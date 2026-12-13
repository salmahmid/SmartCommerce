"""Unit tests for Airflow orchestration planning (no Airflow/Spark/network)."""

from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from mlops.airflow.pipeline_config import (
    HISTORICAL_GOLD_EXPECTED_COUNT,
    PipelineConfigError,
    build_config,
    sanitize_run_id,
)
from mlops.airflow.pipeline_plan import build_pipeline_plan, format_plan, main as plan_main
from mlops.airflow.task_commands import (
    assert_safe_path_arg,
    bronze_kafka_command,
    ensure_no_forbidden_demo,
    publish_bi_command,
    publish_mlflow_command,
    publish_monitoring_command,
)
from mlops.orchestration.validate_run import ValidateRunError, validate_final_run

ROOT = Path(__file__).resolve().parents[1]
DAG_FILE = ROOT / "mlops" / "airflow" / "dags" / "smartcommerce_e2e.py"


def _cfg(**kwargs):
    defaults = dict(
        ingestion_mode="historical",
        publication_mode="dry-run",
        run_id="amal-airflow-plan",
        last_complete_date="2011-12-08",
        project_root_path=ROOT,
        apply_historical_expected_count=True,
    )
    defaults.update(kwargs)
    return build_config(**defaults)


def test_historical_config_valid():
    cfg = _cfg()
    assert cfg.ingestion_mode == "historical"
    assert cfg.expected_gold_count == HISTORICAL_GOLD_EXPECTED_COUNT
    assert cfg.run_dir == ROOT / "data" / "tmp" / "airflow_runs" / "amal-airflow-plan"


def test_kafka_config_valid():
    cfg = _cfg(ingestion_mode="kafka", apply_historical_expected_count=False)
    assert cfg.ingestion_mode == "kafka"
    assert cfg.expected_gold_count is None
    assert cfg.kafka_topic == "smartcommerce.transactions.raw"


def test_reject_unknown_mode():
    with pytest.raises(PipelineConfigError, match="Unknown ingestion_mode"):
        _cfg(ingestion_mode="batch-only")


def test_reject_empty_run_id():
    with pytest.raises(PipelineConfigError, match="required"):
        sanitize_run_id("  ")


def test_reject_path_traversal_run_id():
    with pytest.raises(PipelineConfigError):
        sanitize_run_id("../etc/passwd")
    with pytest.raises(ValueError, match="\\.\\."):
        assert_safe_path_arg(ROOT / "data" / "tmp" / ".." / "secret", label="x")


def test_run_id_stable_across_retry_simulation():
    first = sanitize_run_id("manual__2026-12-09T10:00:00+00:00")
    second = sanitize_run_id("manual__2026-12-09T10:00:00+00:00")
    assert first == second
    assert ":" not in first


def test_run_directories_separated_from_historical_artefacts():
    cfg = _cfg(run_id="amal-airflow-plan")
    assert "amal_run_5hSVrqrl" not in str(cfg.run_dir)
    assert cfg.run_dir.parts[-2:] == ("airflow_runs", "amal-airflow-plan")


def test_historical_artefacts_path_untouched_by_plan(tmp_path, monkeypatch):
    marker = ROOT / "data" / "tmp" / "amal_run_5hSVrqrl" / "ml" / "metrics.json"
    before = marker.read_bytes() if marker.exists() else None
    monkeypatch.chdir(tmp_path)
    assert plan_main(
        [
            "--mode",
            "historical",
            "--publication-mode",
            "dry-run",
            "--run-id",
            "plan-only-1",
            "--last-complete-date",
            "2011-12-08",
        ]
    ) == 0
    assert not (tmp_path / "data").exists()
    if before is not None:
        assert marker.read_bytes() == before


def test_last_complete_date_validation():
    with pytest.raises(PipelineConfigError, match="modern date"):
        _cfg(last_complete_date="2026-12-09")
    cfg = _cfg(last_complete_date="2011-12-08")
    assert cfg.last_complete_date.isoformat() == "2011-12-08"


def test_safe_command_construction_and_spaces():
    cfg = _cfg()
    # Simulate a root with spaces via Path parts check on quoting.
    cmd = publish_bi_command(cfg)
    shell = cmd.shell_joined()
    assert "--dry-run" in cmd.argv
    assert "publish_to_postgres" in shell
    assert ";" not in cmd.argv[0]
    spaced = assert_safe_path_arg("/tmp/my run/dir", label="run")
    assert spaced.endswith("my run/dir")


def test_kafka_command_selected_and_available_now_module():
    cfg = _cfg(ingestion_mode="kafka", apply_historical_expected_count=False)
    cmd = bronze_kafka_command(cfg)
    assert cmd.argv[2] == "mlops.orchestration.run_ingest_kafka_local"
    assert "--bootstrap" in cmd.argv
    assert "--topic" in cmd.argv
    assert cfg.kafka_topic in cmd.argv


def test_historical_plan_has_no_kafka_tasks():
    plan = build_pipeline_plan(_cfg())
    ids = plan.task_ids
    assert "bronze_kafka" not in ids
    assert "kafka_services_check" not in ids
    assert "bronze_batch" in ids


def test_plan_excludes_destructive_demo_and_file_stream_substitute():
    plan = build_pipeline_plan(_cfg(ingestion_mode="kafka", apply_historical_expected_count=False))
    ensure_no_forbidden_demo([task.command for task in plan.tasks])
    joined = " ".join(" ".join(task.command.argv) for task in plan.tasks)
    assert "09_lambda_demo" not in joined
    assert "03_simulate" not in joined
    assert "04_bronze_stream" not in joined


def test_dependencies_silver_gold_analytics_publish():
    plan = build_pipeline_plan(_cfg())
    edges = set(plan.edges())
    assert ("bronze_batch", "silver") in edges
    assert ("silver", "gold") in edges
    assert ("validate_gold_interface", "analytics_kpis") in edges
    assert ("validate_gold_interface", "analytics_forecast") in edges
    assert ("analytics_kpis", "publish_bi") in edges
    assert ("analytics_forecast", "publish_bi") in edges
    assert ("analytics_forecast", "publish_mlflow") in edges
    assert ("collect_pipeline_metrics", "publish_monitoring") in edges
    assert ("publish_bi", "validate_final_run") in edges
    assert ("publish_mlflow", "validate_final_run") in edges
    assert ("publish_monitoring", "validate_final_run") in edges


def test_kafka_plan_silver_waits_for_batch_and_kafka():
    plan = build_pipeline_plan(
        _cfg(ingestion_mode="kafka", apply_historical_expected_count=False)
    )
    silver = next(task for task in plan.tasks if task.task_id == "silver")
    assert set(silver.upstream) == {"bronze_batch", "bronze_kafka"}
    assert silver.trigger_rule == "none_failed"


def test_metrics_output_not_versioned_report():
    cfg = _cfg()
    collect = next(
        task.command
        for task in build_pipeline_plan(cfg).tasks
        if task.task_id == "collect_pipeline_metrics"
    )
    assert str(cfg.metrics_path) in collect.argv
    assert str(cfg.versioned_metrics_report) not in collect.argv


def test_dry_run_flags_present_and_absent_in_live():
    dry = _cfg(publication_mode="dry-run")
    live = _cfg(publication_mode="live")
    assert "--dry-run" in publish_bi_command(dry).argv
    assert "--dry-run" in publish_mlflow_command(dry).argv
    assert "--dry-run" in publish_monitoring_command(dry).argv
    assert "--dry-run" not in publish_bi_command(live).argv
    assert "--dry-run" not in publish_mlflow_command(live).argv
    assert "--dry-run" not in publish_monitoring_command(live).argv


def test_live_preflight_rejects_missing_env(monkeypatch):
    from mlops.orchestration.preflight import PreflightError, check_pipeline

    monkeypatch.delenv("SMARTCOMMERCE_BI_DB_NAME", raising=False)
    monkeypatch.delenv("SMARTCOMMERCE_BI_DB_USER", raising=False)
    monkeypatch.delenv("SMARTCOMMERCE_BI_DB_PASSWORD", raising=False)
    monkeypatch.delenv("MLFLOW_TRACKING_URI", raising=False)
    with pytest.raises(PreflightError, match="Missing required live"):
        check_pipeline("historical", "live", "amal-airflow-plan")


def test_plan_only_has_no_spark_network_or_subprocess_side_effects(capsys, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    code = plan_main(
        [
            "--mode",
            "historical",
            "--publication-mode",
            "dry-run",
            "--run-id",
            "plan-only-hist",
            "--last-complete-date",
            "2011-12-08",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert out.startswith("PLAN ONLY — no pipeline task executed")
    assert "spark_jvm=not_started" in out
    assert "network=not_opened" in out
    assert "run_directory_created=no" in out
    assert not (tmp_path / "data" / "tmp" / "airflow_runs").exists()


def test_plan_kafka_live_lists_prerequisites_without_secret_values(capsys):
    code = plan_main(
        [
            "--mode",
            "kafka",
            "--publication-mode",
            "live",
            "--run-id",
            "plan-only-kafka",
            "--last-complete-date",
            "2011-12-08",
        ]
    )
    assert code == 0
    out = capsys.readouterr().out
    assert "bronze_kafka" in out
    assert "MLFLOW_TRACKING_URI" in out
    assert "SMARTCOMMERCE_BI_DB" in out
    assert "password=" not in out.lower()
    assert "local-dev-only" not in out


def test_graph_cycle_detection():
    plan = build_pipeline_plan(_cfg())
    # Inject a cycle artificially.
    plan.tasks[0] = plan.tasks[0].__class__(
        plan.tasks[0].task_id,
        plan.tasks[0].command,
        upstream=(plan.tasks[-1].task_id,),
    )
    with pytest.raises(PipelineConfigError, match="cycle"):
        plan.assert_acyclic()


def test_partial_exclusive_outputs_refused(tmp_path):
    from mlops.orchestration.preflight import PreflightError, check_init_run_dir

    run_dir = tmp_path / "run"
    (run_dir / "ml").mkdir(parents=True)
    with pytest.raises(PreflightError, match="Exclusive analytics outputs"):
        check_init_run_dir(run_dir)


def test_dag_file_syntax_without_airflow_import():
    source = DAG_FILE.read_text(encoding="utf-8")
    compile(source, str(DAG_FILE), "exec")
    tree = ast.parse(source)
    assert any(
        isinstance(node, ast.Assign)
        and any(getattr(t, "id", None) == "DAG_ID" for t in node.targets)
        for node in tree.body
    )
    assert "09_lambda_demo" not in source
    assert "smartcommerce_e2e" in source
    assert "BranchPythonOperator" in source
    assert "max_active_tasks=1" in source
    assert '"retries": 0' in source or "retries=0" in source


def test_validate_final_distinguishes_dry_run_status(tmp_path):
    run_dir = tmp_path / "run"
    cube = run_dir / "cube"
    cube.mkdir(parents=True)
    (cube / "part-0.parquet").write_bytes(b"PAR1")
    for model in ("seasonal_lag_7", "linear_regression", "random_forest"):
        pred = run_dir / "ml" / "test_predictions" / model
        pred.mkdir(parents=True)
        (pred / "part-0.parquet").write_bytes(b"PAR1")
    (run_dir / "ml" / "metrics.json").write_text(
        json.dumps(
            {
                "selected_by_validation_mae": "random_forest",
                "next_day": {"target_date": "2011-12-09", "prediction": 1.0},
            }
        ),
        encoding="utf-8",
    )
    (run_dir / "pipeline_metrics.json").write_text(
        json.dumps(
            {
                "generated_at": "2026-12-08T21:26:04Z",
                "grain": "aggregate_counts_only",
                "bronze_batch_rows": 1,
                "bronze_stream_rows": None,
                "silver_rows": 1,
                "quarantine_rows": 0,
                "gold_fact_rows": 1,
                "rows_observed_on_both_paths": 0,
                "silver_rows_with_customer_id_missing": 0,
                "silver_cancellation_candidates": 0,
            }
        ),
        encoding="utf-8",
    )
    versioned = tmp_path / "reports" / "ops" / "pipeline_metrics.json"
    versioned.parent.mkdir(parents=True)
    versioned.write_text("{}", encoding="utf-8")
    result = validate_final_run(run_dir, "unit-run", "dry-run", versioned)
    assert result["status"] == "dry_run_validated"
    with pytest.raises(ValidateRunError, match="collides"):
        validate_final_run(run_dir, "unit-run", "dry-run", run_dir / "pipeline_metrics.json")
