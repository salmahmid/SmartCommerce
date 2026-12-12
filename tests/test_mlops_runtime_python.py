"""FIX-01 — runtime Python isolation (no host .venv mutation)."""

from __future__ import annotations

from pathlib import Path

import pytest

from mlops.orchestration.runtime_python import (
    RuntimePythonError,
    assert_no_host_venv_mutation,
    resolve_runtime_python,
)


def test_prefers_smartcommerce_venv(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "proj with spaces"
    root.mkdir()
    host_venv = root / ".venv" / "bin"
    host_venv.mkdir(parents=True)
    (host_venv / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    container = tmp_path / "sc-runtime" / ".venv" / "bin"
    container.mkdir(parents=True)
    (container / "python").write_text("#!/bin/sh\n", encoding="utf-8")
    monkeypatch.setenv("SMARTCOMMERCE_VENV", str(container.parent))
    resolved = resolve_runtime_python(root)
    assert resolved == container / "python"
    # Host .venv untouched
    assert (root / ".venv").is_dir()
    assert not (root / ".venv").is_symlink()


def test_policy_never_mutates(tmp_path: Path) -> None:
    policy = assert_no_host_venv_mutation(tmp_path)
    assert policy["mutates_host_venv"] is False
    assert policy["creates_symlink"] is False


def test_dockerfile_runtime_has_no_host_symlink() -> None:
    text = Path("mlops/infrastructure/Dockerfile.runtime").read_text(encoding="utf-8")
    assert "/opt/sc-runtime/.venv" in text
    assert "smartcommerce-runtime-entrypoint" not in text
    assert 'ln -sfn "${SMARTCOMMERCE_VENV}"' not in text
    assert "${SMARTCOMMERCE_ROOT}/.venv" not in text
    # Java arch symlink remains allowed:
    assert "java-17-openjdk" in text


def test_dag_does_not_source_env_sh() -> None:
    text = Path("mlops/airflow/dags/smartcommerce_e2e.py").read_text(encoding="utf-8")
    # Executable prefix must not source Salma/host env.sh (comments may mention it).
    assert 'source scripts/env.sh; ' not in text
    assert "source mlops/infrastructure/scripts/runtime_python.sh" in text
    assert "data_engineering.bronze.ingest_batch" in text
    assert "--acquire-lock --persist-lock" in text
    assert "release_run_lock" in text


def test_runtime_python_replaces_missing_java_home() -> None:
    text = Path("mlops/infrastructure/scripts/runtime_python.sh").read_text(encoding="utf-8")
    assert "java-17-openjdk-amd64" in text
    assert '! -x "${JAVA_HOME}/bin/java"' in text
    assert "/usr/lib/jvm/java-17-openjdk/bin/java" not in text or "openjdk-amd64" in text


def test_missing_venv_raises(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SMARTCOMMERCE_VENV", raising=False)
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    with pytest.raises(RuntimePythonError):
        resolve_runtime_python(tmp_path)
