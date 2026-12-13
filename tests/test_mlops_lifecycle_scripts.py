"""Static tests for SmartCommerce start/stop scripts."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
START = ROOT / "mlops" / "infrastructure" / "scripts" / "start_smartcommerce.sh"
STOP = ROOT / "mlops" / "infrastructure" / "scripts" / "stop_smartcommerce.sh"


def _run(script: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["SMARTCOMMERCE_ROOT"] = str(ROOT)
    return subprocess.run(
        ["bash", str(script), *args],
        cwd=ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )


def test_scripts_are_executable_bash() -> None:
    assert START.is_file()
    assert STOP.is_file()
    assert os.access(START, os.X_OK)
    assert os.access(STOP, os.X_OK)
    for script in (START, STOP):
        proc = subprocess.run(["bash", "-n", str(script)], check=False, capture_output=True, text=True)
        assert proc.returncode == 0, proc.stderr


def test_start_requires_mode() -> None:
    proc = _run(START)
    assert proc.returncode == 2


def test_start_plan_only_modes() -> None:
    for mode in ("bi", "ml", "streaming", "orchestration", "demo"):
        proc = _run(START, "--mode", mode, "--plan-only")
        assert proc.returncode == 0, proc.stdout + proc.stderr
        assert "PLAN:" in proc.stdout
        assert "no DAG was triggered" in proc.stdout
        assert "docker compose down" not in proc.stdout
        assert "--pull never" in proc.stdout or mode in {"orchestration"}


def test_stop_plan_only_never_downs_or_generic_kills() -> None:
    text = STOP.read_text(encoding="utf-8")
    active = "\n".join(
        line for line in text.splitlines() if line.strip() and not line.strip().startswith("#")
    )
    assert "docker compose down" not in active
    assert "killall" not in active
    assert "pkill" not in active
    proc = _run(STOP, "--mode", "demo", "--plan-only")
    assert proc.returncode == 0, proc.stdout + proc.stderr
    assert "PLAN:" in proc.stdout
    assert "postgres_left_running" in proc.stdout


def test_start_script_forbids_implicit_pull_build() -> None:
    text = START.read_text(encoding="utf-8")
    assert "--pull never" in text
    assert "--no-build" in text
    assert "--no-recreate" in text
    assert "airflow_local_start.sh" in text
    assert "collector_local.sh" in text
