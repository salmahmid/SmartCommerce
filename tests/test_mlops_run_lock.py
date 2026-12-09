"""INT-10 — shared MLOps run lock (advisory; does not cover manual scripts)."""

from __future__ import annotations

from pathlib import Path

import pytest

from mlops.orchestration.run_lock import (
    RunLockError,
    acquire_mlops_run_lock,
    release_mlops_run_lock,
)


def test_acquire_and_conflict(tmp_path: Path) -> None:
    lock = tmp_path / "run.lock"
    info = acquire_mlops_run_lock("run-a", lock_path=lock)
    assert info["run_id"] == "run-a"
    assert lock.is_file()
    with pytest.raises(RunLockError, match="lock held"):
        acquire_mlops_run_lock("run-b", lock_path=lock)
    release_mlops_run_lock()
    # After release, a new acquire should succeed
    info2 = acquire_mlops_run_lock("run-c", lock_path=lock)
    assert info2["run_id"] == "run-c"
    release_mlops_run_lock()
