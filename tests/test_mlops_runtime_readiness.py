"""FIX-06 — static deployment readiness contracts (no Docker pull/build/up)."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "docker-compose.yml"

DUMMY_ENV = {
    "COMPOSE_PROJECT_NAME": "smartcommerce",
    "HOST_BIND": "127.0.0.1",
    "POSTGRES_USER": "smartcommerce",
    "POSTGRES_PASSWORD": "validate_only_postgres",
    "POSTGRES_DB": "smartcommerce",
    "POSTGRES_BI_PASSWORD": "validate_only_bi",
    "POSTGRES_AIRFLOW_PASSWORD": "validate_only_airflow",
    "POSTGRES_MLFLOW_PASSWORD": "validate_only_mlflow",
    "POSTGRES_SUPERSET_PASSWORD": "validate_only_superset",
    "CONNECT_JDBC_PASSWORD": "validate_only_jdbc",
    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": (
        "postgresql+psycopg2://airflow:validate_only_airflow"
        "@postgres:5432/smartcommerce_airflow"
    ),
    "AIRFLOW__CORE__FERNET_KEY": "validate_only_fernet_key_32bytes_pad!!",
    "AIRFLOW__WEBSERVER__SECRET_KEY": "validate_only_webserver_secret",
    "AIRFLOW_ADMIN_PASSWORD": "validate_only_airflow_admin",
    "MLFLOW_BACKEND_STORE_URI": (
        "postgresql://mlflow:validate_only_mlflow@postgres:5432/smartcommerce_mlflow"
    ),
    "SUPERSET_SECRET_KEY": "validate_only_superset_secret",
    "SUPERSET_ADMIN_PASSWORD": "validate_only_superset_admin",
    "SQLALCHEMY_DATABASE_URI": (
        "postgresql+psycopg2://superset:validate_only_superset"
        "@postgres:5432/smartcommerce_superset"
    ),
    "GF_SECURITY_ADMIN_PASSWORD": "validate_only_grafana_admin",
    "GRAFANA_BI_PASSWORD": "validate_only_bi",
}


def _compose(*profiles: str) -> dict:
    env = os.environ.copy()
    env.update(DUMMY_ENV)
    args = ["docker", "compose", "-f", str(COMPOSE)]
    for p in profiles:
        args.extend(["--profile", p])
    args.extend(["config", "--format", "json"])
    proc = subprocess.run(args, cwd=str(ROOT), env=env, text=True, capture_output=True)
    assert proc.returncode == 0, proc.stderr[:400]
    return json.loads(proc.stdout)


def test_no_privileged_no_docker_socket() -> None:
    cfg = _compose(
        "streaming",
        "orchestration",
        "mlops",
        "bi",
        "monitoring",
        "collector",
        "governance-roles",
    )
    for name, svc in (cfg.get("services") or {}).items():
        assert not svc.get("privileged"), name
        for vol in svc.get("volumes") or []:
            blob = json.dumps(vol)
            assert "docker.sock" not in blob


def test_no_unconditional_pip_at_start() -> None:
    text = COMPOSE.read_text(encoding="utf-8")
    assert "pip install --no-cache-dir 'psycopg2-binary==2.9.9'" not in text


def test_grafana_streaming_refresh_aligned() -> None:
    dash = json.loads(
        (
            ROOT
            / "mlops/monitoring/grafana/dashboards/streaming_operations.json"
        ).read_text(encoding="utf-8")
    )
    assert dash["refresh"] == "60s"
    quality = json.loads(
        (
            ROOT / "mlops/monitoring/grafana/dashboards/pipeline_quality.json"
        ).read_text(encoding="utf-8")
    )
    assert quality["refresh"] == "5m"


def test_collector_default_mode_observe_in_compose() -> None:
    text = COMPOSE.read_text(encoding="utf-8")
    assert "COLLECTOR_PUBLISH: ${COLLECTOR_PUBLISH:-false}" in text
    assert '--mode "$${MODE}"' in text or '--mode "$${{MODE}}"' in text or "--mode" in text


def test_readers_documented_not_forced_operational() -> None:
    env = (ROOT / ".env.example").read_text(encoding="utf-8")
    assert "bi_grafana_reader" in env
    assert "bi_superset_reader" in env
    roles = (
        ROOT / "mlops/governance/security/proposed_roles.sql"
    ).read_text(encoding="utf-8")
    assert "SUPERUSER" not in roles.split("Explicit non-goals")[0] or "No SUPERUSER" in roles
    assert "ENABLE_PROPOSED_ROLES" in (
        ROOT / "mlops/infrastructure/scripts/apply_proposed_roles.sh"
    ).read_text(encoding="utf-8")


def test_internal_urls_present() -> None:
    text = COMPOSE.read_text(encoding="utf-8")
    for token in (
        "postgres:5432",
        "kafka:29092",
        "http://kafka-connect:8083",
        "http://mlflow:5000",
    ):
        assert token in text


def test_bind_sources_exist_for_key_mounts() -> None:
    cfg = _compose("monitoring", "collector", "bi")
    for name in ("grafana", "streaming-health-collector", "monitoring-schema-init"):
        svc = cfg["services"][name]
        for vol in svc.get("volumes") or []:
            if isinstance(vol, dict) and vol.get("type") == "bind":
                assert Path(vol["source"]).exists(), f"{name}: {vol['source']}"
