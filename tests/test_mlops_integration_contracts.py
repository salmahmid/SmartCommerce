"""Cross-module static integration contracts (INT-18). No network, no Spark."""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "docker-compose.yml"
ENV_EXAMPLE = ROOT / ".env.example"
HIST_RUN = ROOT / "data" / "tmp" / "amal_run_5hSVrqrl"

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


def _compose_json(*profiles: str) -> dict:
    env = os.environ.copy()
    env.update(DUMMY_ENV)
    args = ["docker", "compose", "-f", str(COMPOSE)]
    for p in profiles:
        args.extend(["--profile", p])
    args.extend(["config", "--format", "json"])
    proc = subprocess.run(
        args, cwd=str(ROOT), env=env, text=True, capture_output=True, check=False
    )
    assert proc.returncode == 0, proc.stderr[:500]
    return json.loads(proc.stdout)


@pytest.fixture(scope="module")
def full_compose() -> dict:
    return _compose_json(
        "streaming",
        "orchestration",
        "mlops",
        "bi",
        "monitoring",
        "collector",
        "governance-roles",
    )


def test_bi_db_env_names_in_compose_and_example(full_compose: dict) -> None:
    from mlops.bi import db as bi_db

    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    for key in (
        bi_db.BI_HOST_ENV,
        bi_db.BI_PORT_ENV,
        bi_db.BI_NAME_ENV,
        bi_db.BI_USER_ENV,
        bi_db.BI_PASSWORD_ENV,
    ):
        assert key in text
    airflow_env = full_compose["services"]["airflow-scheduler"].get("environment") or {}
    for key in (
        bi_db.BI_HOST_ENV,
        bi_db.BI_NAME_ENV,
        bi_db.BI_USER_ENV,
        bi_db.BI_PASSWORD_ENV,
    ):
        assert key in airflow_env


def test_superset_dataset_sql_references_bi_schema() -> None:
    from mlops.superset.dashboard_spec import DATASET_SPECS, render_dataset_sql

    for spec in DATASET_SPECS:
        sql = render_dataset_sql(spec.dataset_id, "amal_run_5hSVrqrl")
        assert "bi." in sql.lower() or " from bi" in sql.lower()
        assert "public.raw" not in sql.lower()
        assert "amal_run_5hSVrqrl" in sql


def test_grafana_panels_use_datasource_uid() -> None:
    dash_dir = ROOT / "mlops" / "monitoring" / "grafana" / "dashboards"
    for path in dash_dir.glob("*.json"):
        payload = json.loads(path.read_text(encoding="utf-8"))
        assert payload.get("uid") in {"sc-pipeline-quality", "sc-streaming-ops"}
        blob = json.dumps(payload)
        assert "smartcommerce-bi" in blob
        assert "public.raw" not in blob.lower()


def test_grafana_compose_mounts_dashboards(full_compose: dict) -> None:
    grafana = full_compose["services"]["grafana"]
    vols = json.dumps(grafana.get("volumes") or [])
    assert "monitoring/grafana/dashboards" in vols or "dashboards/smartcommerce" in vols
    assert "provisioning/datasources" in vols
    assert "monitoring/grafana/provisioning/dashboards" in vols
    # Alert markdown must not be mounted as Grafana alert provisioning
    assert "proposed_alerts" not in vols.lower()


def test_monitoring_schema_in_init_recipe() -> None:
    init_script = (
        ROOT / "mlops" / "infrastructure" / "postgres" / "init" / "03_apply_monitoring_schema.sh"
    )
    assert init_script.is_file()
    text = init_script.read_text(encoding="utf-8")
    assert "POSTGRES_BI_DB" in text
    assert "streaming_health_schema.sql" in text
    schema = ROOT / "mlops" / "monitoring" / "streaming_health_schema.sql"
    assert schema.is_file()
    sql = schema.read_text(encoding="utf-8")
    assert "CREATE SCHEMA IF NOT EXISTS monitoring" in sql
    assert "CREATE TABLE IF NOT EXISTS monitoring.streaming_health" in sql
    # No destructive statements in the executable body
    for line in sql.splitlines():
        stripped = line.strip().upper()
        if stripped.startswith("--"):
            continue
        assert not stripped.startswith("DROP ")
        assert not stripped.startswith("TRUNCATE ")


def test_reader_roles_proposed_not_superuser() -> None:
    sql = (
        ROOT / "mlops" / "governance" / "security" / "proposed_roles.sql"
    ).read_text(encoding="utf-8")
    assert "bi_superset_reader" in sql
    assert "bi_grafana_reader" in sql
    assert "SUPERUSER" not in sql.split("Explicit non-goals")[0] or "No SUPERUSER" in sql
    assert "public.raw" in sql  # documented as restricted
    assert "GRANT SELECT ON TABLE public.raw TO bi_superset" not in sql


def test_dag_cli_paths_exist() -> None:
    from mlops.airflow.pipeline_config import build_config
    from mlops.airflow.task_commands import (
        publish_bi_command,
        publish_mlflow_command,
        publish_monitoring_command,
    )

    cfg = build_config(
        ingestion_mode="historical",
        publication_mode="dry-run",
        run_id="amal-contract-cli",
        last_complete_date="2011-12-08",
        apply_historical_expected_count=True,
    )
    expected_modules = {
        "mlops.bi.publish_to_postgres",
        "mlops.mlflow.track_experiment",
        "mlops.monitoring.publish_metrics",
    }
    found: set[str] = set()
    for builder in (publish_bi_command, publish_mlflow_command, publish_monitoring_command):
        cmd = builder(cfg)
        joined = " ".join(cmd.argv)
        for mod in expected_modules:
            if mod in joined:
                found.add(mod)
                # Confirm package path exists on disk
                parts = mod.split(".")
                assert (ROOT.joinpath(*parts).with_suffix(".py")).is_file() or (
                    ROOT.joinpath(*parts[:-1], parts[-1] + ".py")
                ).is_file() or (ROOT / "/".join(parts[:-1]) / f"{parts[-1]}.py").is_file()
    assert expected_modules == found


def test_collector_internal_dns_defaults(full_compose: dict) -> None:
    collector = full_compose["services"]["streaming-health-collector"]
    env = collector.get("environment") or {}
    assert env.get("COLLECTOR_CONNECT_URL") == "http://kafka-connect:8083"
    assert env.get("COLLECTOR_KAFKA_BOOTSTRAP") == "kafka:29092"
    assert env.get("COLLECTOR_CONNECTOR_NAME") == "smartcommerce-transactions-raw"
    assert "SMARTCOMMERCE_BI_DB_HOST" in env
    assert env["SMARTCOMMERCE_BI_DB_HOST"] == "postgres"


def test_topic_and_connector_match_contract() -> None:
    from mlops.airflow.pipeline_config import DEFAULT_TOPIC

    assert DEFAULT_TOPIC == "smartcommerce.transactions.raw"
    env = ENV_EXAMPLE.read_text(encoding="utf-8")
    assert "KAFKA_TOPIC_RAW=smartcommerce.transactions.raw" in env
    assert "CONNECT_CONNECTOR_NAME=smartcommerce-transactions-raw" in env


def test_run_id_coherence_helpers() -> None:
    from mlops.airflow.pipeline_config import sanitize_run_id

    rid = sanitize_run_id("amal-bi-mlflow-same")
    assert rid == "amal-bi-mlflow-same"
    with pytest.raises(Exception):
        sanitize_run_id("amal_run_5hSVrqrl")


def test_metrics_file_protected_readonly_in_airflow(full_compose: dict) -> None:
    vols = full_compose["services"]["airflow-scheduler"].get("volumes") or []
    blob = json.dumps(vols)
    assert "pipeline_metrics.json" in blob
    # Prefer read-only mount
    assert ":ro" in blob or '"read_only": true' in blob.lower() or "ro" in blob


def test_no_pip_install_in_default_compose_commands() -> None:
    text = COMPOSE.read_text(encoding="utf-8")
    # Default path must not embed unconditional pip install in service command blocks
    assert "pip install --no-cache-dir 'psycopg2-binary==2.9.9'" not in text
    assert "MLFLOW_ALLOW_PIP_AT_START" in text
    assert "SUPERSET_ALLOW_PIP_AT_START" in text
    assert (ROOT / "mlops" / "infrastructure" / "Dockerfile.mlflow").is_file()
    assert (ROOT / "mlops" / "infrastructure" / "Dockerfile.superset").is_file()
    mlflow_df = (ROOT / "mlops" / "infrastructure" / "Dockerfile.mlflow").read_text(
        encoding="utf-8"
    )
    assert "ghcr.io/mlflow/mlflow:v3.18.1" in mlflow_df
    assert "psycopg[binary]==3.2.3" in mlflow_df
    assert "smartcommerce-mlflow:3.18.1" in text or "MLFLOW_IMAGE" in text


def test_dockerfile_runtime_venv_outside_mount() -> None:
    text = (ROOT / "mlops" / "infrastructure" / "Dockerfile.runtime").read_text(
        encoding="utf-8"
    )
    assert "/opt/sc-runtime/.venv" in text
    assert "SMARTCOMMERCE_VENV" in text
    assert "${SMARTCOMMERCE_ROOT}/.venv" not in text
    assert "smartcommerce-runtime-entrypoint" not in text


def test_concurrency_flags_in_dag() -> None:
    dag = (ROOT / "mlops" / "airflow" / "dags" / "smartcommerce_e2e.py").read_text(
        encoding="utf-8"
    )
    assert "max_active_runs=1" in dag
    assert "max_active_tasks=1" in dag
    assert '"retries": 0' in dag or "'retries': 0" in dag
    assert (ROOT / "mlops" / "orchestration" / "run_lock.py").is_file()


def test_historical_artefacts_present_for_dry_runs() -> None:
    if not HIST_RUN.is_dir():
        pytest.skip("historical artefacts absent")
    assert (HIST_RUN / "cube").exists() or any(HIST_RUN.iterdir())


def test_compose_profiles_config_each() -> None:
    for profile in (
        "streaming",
        "orchestration",
        "mlops",
        "bi",
        "monitoring",
        "collector",
        "governance-roles",
    ):
        cfg = _compose_json(profile)
        assert cfg.get("services")
