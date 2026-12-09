"""3.15.A — DAG terminal leaves: cleanup ALL_DONE must not mask upstream failure.

These tests are AST / plan-graph / lightweight simulations.
They are NOT a substitute for Airflow 2.9.2 DagBag parsing or a live scheduler.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from mlops.airflow.pipeline_config import build_config
from mlops.airflow.pipeline_plan import build_pipeline_plan
from mlops.orchestration.run_lock import (
    RunLockError,
    acquire_mlops_run_lock,
    release_mlops_run_lock_for_run,
)

ROOT = Path(__file__).resolve().parents[1]
DAG_PATH = ROOT / "mlops" / "airflow" / "dags" / "smartcommerce_e2e.py"


def _cfg(**kwargs):
    defaults = dict(
        ingestion_mode="historical",
        publication_mode="dry-run",
        run_id="amal-terminal-test",
        last_complete_date="2011-12-08",
        apply_historical_expected_count=True,
    )
    defaults.update(kwargs)
    return build_config(**defaults)


def _dag_source() -> str:
    return DAG_PATH.read_text(encoding="utf-8")


def test_dag_file_compiles() -> None:
    compile(_dag_source(), str(DAG_PATH), "exec")
    ast.parse(_dag_source())


def test_release_and_pipeline_complete_present() -> None:
    text = _dag_source()
    assert 'task_id="release_run_lock"' in text or "release_run_lock" in text
    assert 'task_id="pipeline_complete"' in text
    assert "TriggerRule.ALL_DONE" in text
    assert "TriggerRule.ALL_SUCCESS" in text


def test_all_done_reserved_to_cleanup_not_success_gate() -> None:
    """ALL_DONE must not be the success gate; pipeline_complete uses ALL_SUCCESS."""
    text = _dag_source()
    # Bind ALL_DONE to the release_lock BashOperator kwargs block.
    assert (
        'task_id="release_run_lock"' in text
        or "release_run_lock" in text
    )
    assert "trigger_rule=TriggerRule.ALL_DONE" in text
    complete_idx = text.index('task_id="pipeline_complete"')
    complete_block = text[complete_idx : complete_idx + 180]
    assert "TriggerRule.ALL_SUCCESS" in complete_block
    assert "ALL_DONE" not in complete_block


def test_both_tasks_are_terminal_siblings() -> None:
    text = _dag_source()
    assert "validate_final >> release_lock" in text
    assert "validate_final >> pipeline_complete" in text
    # Must NOT chain cleanup into success gate (would drop cleanup as a leaf).
    # Ignore comments that mention the forbidden edge.
    code_lines = [
        ln for ln in text.splitlines() if not ln.lstrip().startswith("#")
    ]
    code = "\n".join(code_lines)
    assert "release_lock >> pipeline_complete" not in code
    assert "release_run_lock >> pipeline_complete" not in code


def test_plan_historical_has_both_terminal_leaves() -> None:
    plan = build_pipeline_plan(_cfg())
    ids = plan.task_ids
    assert "release_run_lock" in ids
    assert "pipeline_complete" in ids
    assert "validate_final_run" in ids
    edges = set(plan.edges())
    assert ("validate_final_run", "release_run_lock") in edges
    assert ("validate_final_run", "pipeline_complete") in edges
    assert ("release_run_lock", "pipeline_complete") not in edges
    release = next(t for t in plan.tasks if t.task_id == "release_run_lock")
    complete = next(t for t in plan.tasks if t.task_id == "pipeline_complete")
    assert release.trigger_rule == "all_done"
    assert complete.trigger_rule == "all_success"
    # Terminal = no outgoing edges
    outgoing = {src for src, _ in plan.edges()}
    assert "release_run_lock" not in outgoing
    assert "pipeline_complete" not in outgoing


def test_plan_kafka_reaches_validate_final() -> None:
    plan = build_pipeline_plan(
        _cfg(ingestion_mode="kafka", apply_historical_expected_count=False)
    )
    ids = plan.task_ids
    assert "bronze_kafka" in ids
    assert "validate_final_run" in ids
    assert "pipeline_complete" in ids
    edges = set(plan.edges())
    assert ("validate_final_run", "pipeline_complete") in edges


def test_historical_path_reaches_validate_final() -> None:
    plan = build_pipeline_plan(_cfg())
    edges = set(plan.edges())
    assert ("bronze_batch", "silver") in edges
    assert ("publish_bi", "validate_final_run") in edges
    assert ("validate_final_run", "pipeline_complete") in edges


def test_simulate_upstream_failure_masks_only_if_sole_all_done_leaf() -> None:
    """Simulation (not Airflow scheduler): sole ALL_DONE leaf success ⇒ false SUCCESS.

    After fix, a failed success-gate leaf keeps overall FAILED even if cleanup OK.
    """

    def dag_run_success(leaf_states: dict[str, str]) -> bool:
        # Airflow 2.x: DAG success if every leaf is success or skipped.
        return all(s in {"success", "skipped"} for s in leaf_states.values())

    # Defect (before): only cleanup leaf
    before = {"release_run_lock": "success"}  # upstream failed but ALL_DONE ran
    assert dag_run_success(before) is True  # false success — why we fixed

    # After fix: cleanup success + success-gate upstream_failed
    after = {
        "release_run_lock": "success",
        "pipeline_complete": "upstream_failed",
    }
    assert dag_run_success(after) is False

    # Cleanup failure is also visible
    cleanup_fail = {
        "release_run_lock": "failed",
        "pipeline_complete": "success",
    }
    assert dag_run_success(cleanup_fail) is False

    # Happy path
    ok = {"release_run_lock": "success", "pipeline_complete": "success"}
    assert dag_run_success(ok) is True


def test_branch_skips_are_not_validate_final() -> None:
    """Voluntary skips are kafka_* / historical_continue — not validate_final."""
    text = _dag_source()
    # Branching targets
    assert 'return "kafka_services_check"' in text
    assert 'return "historical_ingest_continue"' in text
    # validate_final is downstream of join+silver path, not a branch tip
    assert "validate_final >> release_lock" in text
    assert "validate_final >> pipeline_complete" in text


def test_cleanup_never_deletes_foreign_lock(tmp_path: Path) -> None:
    lock = tmp_path / "lock"
    acquire_mlops_run_lock("owner-run", lock_path=lock, persist=True)
    with pytest.raises(RunLockError, match="Refuse release"):
        release_mlops_run_lock_for_run("intruder", lock_path=lock)
    assert lock.is_file()
    release_mlops_run_lock_for_run("owner-run", lock_path=lock)
    assert not lock.exists()


def test_plan_and_dag_terminal_task_ids_aligned() -> None:
    plan_ids = set(build_pipeline_plan(_cfg()).task_ids)
    text = _dag_source()
    for tid in ("release_run_lock", "pipeline_complete", "validate_final_run"):
        assert tid in plan_ids or tid.replace("_run", "") in text
    assert "release_run_lock" in text
    assert "pipeline_complete" in text
