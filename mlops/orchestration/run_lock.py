"""Shared advisory lock for Amal-controlled MLOps pipeline runs.

Status: IMPLEMENTED (file lock) — does NOT protect Salma/Soumia scripts that
bypass this module. Concurrent manual Spark jobs remain possible.

Never deletes run directories. Lock files are released on process exit / context exit.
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
    """Raised when the MLOps run lock cannot be acquired."""


def default_lock_path(root: Path | None = None) -> Path:
    base = Path(root) if root is not None else project_root()
    return base / "data" / "tmp" / ".smartcommerce_mlops_run.lock"


@dataclass
class RunLockHandle:
    path: Path
    run_id: str
    pid: int
    acquired_at: float
    _fd: int | None = None

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            os.close(self._fd)
        except OSError:
            pass
        self._fd = None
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
            "scope": "amal_mlops_controlled_only",
            "note": "Does not protect manual scripts that skip this lock",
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
) -> dict[str, Any]:
    """Acquire an exclusive non-blocking flock-style lock via O_EXCL create.

    If a lock file exists but the recorded PID is dead and older than
    *stale_seconds*, refuse automatic takeover — operator must remove manually
    (non-destructive policy: never auto-delete another run's directory).
    """
    global _ACTIVE
    path = Path(lock_path) if lock_path is not None else default_lock_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)

    payload = {
        "run_id": run_id,
        "pid": os.getpid(),
        "acquired_at": time.time(),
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
            f"pid={holder_pid} alive={alive} age_s={age:.0f}. "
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

    handle = RunLockHandle(
        path=path,
        run_id=run_id,
        pid=payload["pid"],
        acquired_at=payload["acquired_at"],
        _fd=fd,
    )
    _ACTIVE = handle

    def _cleanup() -> None:
        handle.release()

    atexit.register(_cleanup)
    return handle.to_dict()


def release_mlops_run_lock() -> None:
    global _ACTIVE
    if _ACTIVE is not None:
        _ACTIVE.release()
        _ACTIVE = None
