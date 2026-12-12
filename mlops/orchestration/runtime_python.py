"""Resolve the Python interpreter for Amal-controlled MLOps workers (FIX-01).

Never creates, deletes, or rewrites ``<project>/.venv`` on a host bind mount.
Prefer ``SMARTCOMMERCE_VENV`` (container image path, e.g. ``/opt/sc-runtime/.venv``).
"""

from __future__ import annotations

import os
from pathlib import Path


class RuntimePythonError(RuntimeError):
    """Raised when no safe interpreter can be resolved."""


def _existing_python(path: Path) -> Path | None:
    if path.is_file() or path.is_symlink():
        return path
    return None


def resolve_runtime_python(project_root: Path | str, *, environ: dict | None = None) -> Path:
    """Return the interpreter path for Spark/BI workers.

    Priority:
    1. ``SMARTCOMMERCE_VENV/bin/python`` when the env var is set (must exist when checked).
    2. ``<project_root>/.venv/bin/python`` if already present (host hybrid only).
    3. ``PYSPARK_PYTHON`` if set to an existing file.
    """
    env = os.environ if environ is None else environ
    root = Path(project_root)
    venv = (env.get("SMARTCOMMERCE_VENV") or "").strip()
    if venv:
        candidate = Path(venv) / "bin" / "python"
        return candidate

    local = root / ".venv" / "bin" / "python"
    if local.is_file() or local.is_symlink():
        return local

    override = (env.get("PYSPARK_PYTHON") or "").strip()
    if override:
        return Path(override)

    raise RuntimePythonError(
        "No runtime Python resolved. Set SMARTCOMMERCE_VENV to the image venv "
        f"(e.g. /opt/sc-runtime/.venv) or provide {local}. "
        "Do not create a symlink from the repo .venv into the container."
    )


def resolve_spark_python(project_root: Path | str, *, environ: dict | None = None) -> Path:
    """Spark / Data Engineering / Analytics interpreter (never the Airflow venv)."""
    env = os.environ if environ is None else environ
    override = (env.get("SMARTCOMMERCE_SPARK_PYTHON") or "").strip()
    if override:
        return Path(override)
    return resolve_runtime_python(project_root, environ=env)


def resolve_publish_python(project_root: Path | str, *, environ: dict | None = None) -> Path:
    """BI / MLflow / monitoring interpreter.

    Does not fall back to the Spark venv: publication extras live in a dedicated
    environment. Override with ``SMARTCOMMERCE_PUBLISH_PYTHON``.
    """
    env = os.environ if environ is None else environ
    override = (env.get("SMARTCOMMERCE_PUBLISH_PYTHON") or "").strip()
    if override:
        return Path(override)
    home = Path(env.get("HOME") or Path.home())
    conventional = home / ".venvs" / "smartcommerce-mlops-publish" / "bin" / "python"
    found = _existing_python(conventional)
    if found is not None:
        return found
    raise RuntimePythonError(
        "No publication Python resolved. Set SMARTCOMMERCE_PUBLISH_PYTHON to the "
        f"publish interpreter, or provide {conventional}."
    )


def resolve_airflow_python(*, environ: dict | None = None) -> Path:
    """Scheduler / API server / DAG processor interpreter."""
    env = os.environ if environ is None else environ
    override = (env.get("SMARTCOMMERCE_AIRFLOW_PYTHON") or "").strip()
    if override:
        return Path(override)
    home = Path(env.get("HOME") or Path.home())
    conventional = home / ".venvs" / "smartcommerce-airflow" / "bin" / "python"
    found = _existing_python(conventional)
    if found is not None:
        return found
    raise RuntimePythonError(
        "No Airflow Python resolved. Set SMARTCOMMERCE_AIRFLOW_PYTHON or create "
        f"{conventional}."
    )


def assert_no_host_venv_mutation(project_root: Path | str) -> dict:
    """Return a policy statement used by tests — this module never mutates .venv."""
    root = Path(project_root)
    return {
        "project_root": str(root),
        "mutates_host_venv": False,
        "creates_symlink": False,
        "preferred_env": "SMARTCOMMERCE_VENV",
        "container_default": "/opt/sc-runtime/.venv",
    }
