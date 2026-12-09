"""FIX-02 — shared MLOps run lock (process + persist modes)."""

from __future__ import annotations

from pathlib import Path

import pytest

from mlops.orchestration.run_lock import (
    RunLockError,
    acquire_mlops_run_lock,
    release_mlops_run_lock,
    release_mlops_run_lock_for_run,
)


def test_acquire_and_conflict(tmp_path: Path) -> None:
    lock = tmp_path / "run.lock"
    info = acquire_mlops_run_lock("run-a", lock_path=lock)
    assert info["run_id"] == "run-a"
    assert lock.is_file()
    with pytest.raises(RunLockError, match="lock held"):
        acquire_mlops_run_lock("run-b", lock_path=lock)
    release_mlops_run_lock()
    info2 = acquire_mlops_run_lock("run-c", lock_path=lock)
    assert info2["run_id"] == "run-c"
    release_mlops_run_lock()


def test_persist_survives_process_release_api(tmp_path: Path) -> None:
    lock = tmp_path / "persist.lock"
    info = acquire_mlops_run_lock("dag-run-1", lock_path=lock, persist=True)
    assert info["persist"] is True
    assert lock.is_file()
    # Process-scoped release must not delete persistent lock.
    release_mlops_run_lock()
    assert lock.is_file()
    with pytest.raises(RunLockError, match="Refuse release"):
        release_mlops_run_lock_for_run("other-run", lock_path=lock)
    assert lock.is_file()
    out = release_mlops_run_lock_for_run("dag-run-1", lock_path=lock)
    assert out["released"] is True
    assert not lock.exists()


def test_wrong_owner_cannot_steal(tmp_path: Path) -> None:
    lock = tmp_path / "owned.lock"
    acquire_mlops_run_lock("owner", lock_path=lock, persist=True)
    with pytest.raises(RunLockError):
        acquire_mlops_run_lock("intruder", lock_path=lock, persist=True)
    release_mlops_run_lock_for_run("owner", lock_path=lock)
