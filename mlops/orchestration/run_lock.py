"""Shared advisory lock for Amal-controlled MLOps pipeline runs (FIX-02).

Two modes:
1. **Process-scoped** (default): hold an open fd; release via atexit / explicit release.
   Suitable for single-process CLI jobs.
2. **Persist across Airflow tasks** (``persist=True``): write lock file, close fd, keep
   file until ``release_mlops_run_lock_for_run(run_id)``. Required because each Bash
   task is a separate process — a preflight-only lock cannot cover the DAG.

Does NOT protect Salma/Soumia scripts that bypass this module.
Never deletes run directories. Never auto-deletes a lock owned by another run_id.
"""

from __future__ import annotations

import atexit
import json
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from mlops.airflow.pipeline_config import project_root


class RunLockError(RuntimeError):
    """Raised when the MLOps run lock cannot be acquired or released safely."""


def default_lock_path(root: Path | None = None) -> Path:
    base = Path(root) if root is not None else project_root()
    return base / "data" / "tmp" / ".smartcommerce_mlops_run.lock"


@dataclass
class RunLockHandle:
    path: Path
    run_id: str
    pid: int
    acquired_at: float
    persist: bool = False
    _fd: int | None = None

    def release(self) -> None:
        if self._fd is not None:
            try:
                os.close(self._fd)
            except OSError:
                pass
            self._fd = None
        if self.persist:
            # Persistent locks are released only via release_mlops_run_lock_for_run.
            return
        try:
            if self.path.exists():
                self.path.unlink()
        except OSError:
            pass

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "run_id": self.run_id,
            "pid": self.pid,
            "acquired_at": self.acquired_at,
            "persist": self.persist,
            "scope": "amal_mlops_controlled_only",
            "note": (
                "Does not protect manual scripts that skip this lock. "
                "persist=True keeps the file until explicit release by matching run_id."
            ),
        }


_ACTIVE: RunLockHandle | None = None


def _read_holder(path: Path) -> dict[str, Any] | None:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None


def acquire_mlops_run_lock(
    run_id: str,
    *,
    root: Path | None = None,
    lock_path: Path | None = None,
    stale_seconds: float = 86_400.0,
    persist: bool = False,
) -> dict[str, Any]:
    """Acquire exclusive lock via O_EXCL create.

    persist=False: keep fd open; atexit releases (single process).
    persist=True: close fd after write; file remains until matching run_id release.
    Stale locks are never auto-deleted.
    """
    global _ACTIVE
    path = Path(lock_path) if lock_path is not None else default_lock_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "run_id": run_id,
        "pid": os.getpid(),
        "acquired_at": time.time(),
        "persist": persist,
        "hostname": os.uname().nodename if hasattr(os, "uname") else "unknown",
    }

    try:
        fd = os.open(str(path), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    except FileExistsError as exc:
        holder = _read_holder(path) or {}
        holder_pid = holder.get("pid")
        age = time.time() - float(holder.get("acquired_at") or 0)
        alive = False
        if isinstance(holder_pid, int):
            try:
                os.kill(holder_pid, 0)
                alive = True
            except OSError:
                alive = False
        raise RunLockError(
            f"MLOps run lock held at {path} by run_id={holder.get('run_id')!r} "
            f"pid={holder_pid} alive={alive} age_s={age:.0f} "
            f"persist={holder.get('persist')}. "
            "Refuse automatic deletion of lock or run directories. "
            "Wait for the other Amal-controlled job, or remove the stale lock "
            f"file manually after confirming no worker is active "
            f"(stale threshold hint={stale_seconds:.0f}s)."
        ) from exc

    try:
        os.write(fd, json.dumps(payload, indent=2).encode("utf-8"))
    except OSError:
        os.close(fd)
        try:
            path.unlink()
        except OSError:
            pass
        raise

    if persist:
        os.close(fd)
        fd = None  # type: ignore[assignment]

    handle = RunLockHandle(
        path=path,
        run_id=run_id,
        pid=payload["pid"],
        acquired_at=payload["acquired_at"],
        persist=persist,
        _fd=fd,
    )
    _ACTIVE = handle

    if not persist:

        def _cleanup() -> None:
            handle.release()

        atexit.register(_cleanup)

    return handle.to_dict()


def release_mlops_run_lock() -> None:
    """Release process-scoped lock held by this process."""
    global _ACTIVE
    if _ACTIVE is not None:
        if _ACTIVE.persist:
            # Must use release_mlops_run_lock_for_run for persistent locks.
            _ACTIVE = None
            return
        _ACTIVE.release()
        _ACTIVE = None


def release_mlops_run_lock_for_run(
    run_id: str,
    *,
    root: Path | None = None,
    lock_path: Path | None = None,
) -> dict[str, Any]:
    """Release a persistent lock only when holder.run_id matches *run_id*."""
    global _ACTIVE
    path = Path(lock_path) if lock_path is not None else default_lock_path(root)
    if not path.exists():
        return {"released": False, "reason": "absent", "path": str(path)}
    holder = _read_holder(path) or {}
    if holder.get("run_id") != run_id:
        raise RunLockError(
            f"Refuse release: lock at {path} owned by run_id={holder.get('run_id')!r}, "
            f"not {run_id!r}"
        )
    path.unlink()
    if _ACTIVE is not None and _ACTIVE.path == path:
        _ACTIVE = None
    return {"released": True, "run_id": run_id, "path": str(path)}
