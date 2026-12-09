"""Static unit tests for SmartCommerce root Compose infrastructure.

Uses `docker compose config --format json` when available. Does not start
containers, pull images, build, or create volumes.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE_FILE = ROOT / "docker-compose.yml"
ENV_EXAMPLE = ROOT / ".env.example"
SALMA_COMPOSE = ROOT / "data_engineering" / "ops" / "local" / "docker-compose.yml"
METRICS = ROOT / "reports" / "ops" / "pipeline_metrics.json"

EXPECTED_PROFILES = {
    "streaming",
    "orchestration",
    "mlops",
    "bi",
    "monitoring",
    "collector",
    "governance-roles",
}
EXPECTED_SERVICES = {
    "postgres",
    "kafka",
    "kafka-connect",
    "connect-init",
    "airflow-init",
    "airflow-scheduler",
    "airflow-webserver",
    "mlflow",
    "bi-schema-init",
    "monitoring-schema-init",
    "proposed-roles-init",
    "superset",
    "grafana",
    "streaming-health-collector",
}

BI_ENV_NAMES = (
    "SMARTCOMMERCE_BI_DB_HOST",
    "SMARTCOMMERCE_BI_DB_PORT",
    "SMARTCOMMERCE_BI_DB_NAME",
    "SMARTCOMMERCE_BI_DB_USER",
    "SMARTCOMMERCE_BI_DB_PASSWORD",
)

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


def _compose_env() -> dict[str, str]:
    env = os.environ.copy()
    env.update(DUMMY_ENV)
    return env


def _run_compose(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
        cwd=str(ROOT),
        env=_compose_env(),
        text=True,
        capture_output=True,
        check=False,
    )


@pytest.fixture(scope="module")
def compose_config() -> dict:
    if not COMPOSE_FILE.is_file():
        pytest.fail(f"missing compose file: {COMPOSE_FILE}")
    proc = _run_compose(
        "--profile",
        "streaming",
        "--profile",
        "orchestration",
        "--profile",
        "mlops",
        "--profile",
        "bi",
        "--profile",
        "monitoring",
        "--profile",
        "collector",
        "--profile",
        "governance-roles",
        "config",
        "--format",
        "json",
    )
    if proc.returncode != 0:
        pytest.fail(
            "docker compose config failed (no secrets printed): "
            f"exit={proc.returncode} stderr_len={len(proc.stderr)}"
        )
    return json.loads(proc.stdout)


@pytest.fixture(scope="module")
def services(compose_config: dict) -> dict:
    return compose_config.get("services") or {}


def test_compose_and_env_example_exist() -> None:
    assert COMPOSE_FILE.is_file()
    assert ENV_EXAMPLE.is_file()


def test_project_name_distinct_from_salma(compose_config: dict) -> None:
    name = compose_config.get("name")
    assert name == "smartcommerce"
    assert name != "smartcommerce-salma-stream"
    salma_text = SALMA_COMPOSE.read_text(encoding="utf-8")
    assert "name: smartcommerce-salma-stream" in salma_text


def test_expected_services_present(services: dict) -> None:
    assert EXPECTED_SERVICES.issubset(set(services))


def test_profiles_present(compose_config: dict, services: dict) -> None:
    declared = set(compose_config.get("profiles") or [])
    # Compose may list profiles at top-level and/or on services.
    from_services: set[str] = set()
    for svc in services.values():
        from_services.update(svc.get("profiles") or [])
    found = declared | from_services
    assert EXPECTED_PROFILES.issubset(found)
    assert "profiles" not in (services.get("postgres") or {})


def test_no_dependency_cycles(services: dict) -> None:
    graph = {
        name: set((svc.get("depends_on") or {}).keys())
        for name, svc in services.items()
    }

    def visit(node: str, stack: list[str], seen: set[str]) -> None:
        if node in stack:
            cycle = " -> ".join(stack[stack.index(node) :] + [node])
            raise AssertionError(f"dependency cycle: {cycle}")
        if node in seen:
            return
        seen.add(node)
        stack.append(node)
        for nxt in graph.get(node, ()):
            visit(nxt, stack, seen)
        stack.pop()

    seen: set[str] = set()
    for name in graph:
        visit(name, [], seen)


def test_depends_on_targets_exist(services: dict) -> None:
    for name, svc in services.items():
        for dep in (svc.get("depends_on") or {}):
            assert dep in services, f"{name} depends on missing {dep}"


def test_profile_dependency_coherence(services: dict) -> None:
    """A profiled service may only depend on shared or same-profile services,
    except documented orchestration→mlflow soft DNS (no hard depends_on)."""
    for name, svc in services.items():
        profiles = set(svc.get("profiles") or [])
        for dep_name, dep_spec in (svc.get("depends_on") or {}).items():
            dep = services[dep_name]
            dep_profiles = set(dep.get("profiles") or [])
            if not dep_profiles:
                continue  # shared postgres
            if profiles and dep_profiles.isdisjoint(profiles):
                raise AssertionError(
                    f"{name} profiles={profiles} depends on {dep_name} "
                    f"profiles={dep_profiles}"
                )
            assert isinstance(dep_spec, dict)


def test_no_latest_image_tags(services: dict) -> None:
    for name, svc in services.items():
        image = svc.get("image") or ""
        assert image, f"{name} missing image"
        assert not image.endswith(":latest"), f"{name} uses latest: {image}"
        assert ":latest" not in image


def test_no_privileged_and_no_docker_socket(services: dict) -> None:
    for name, svc in services.items():
        assert not svc.get("privileged"), f"{name} is privileged"
        for vol in svc.get("volumes") or []:
            src = ""
            if isinstance(vol, str):
                src = vol.split(":")[0]
                full = vol
            elif isinstance(vol, dict):
                src = str(vol.get("source") or "")
                full = json.dumps(vol)
            else:
                full = str(vol)
            assert "/var/run/docker.sock" not in full
            assert src != "/var/run/docker.sock"


def test_no_hardcoded_real_passwords_in_compose_source() -> None:
    text = COMPOSE_FILE.read_text(encoding="utf-8")
    # Placeholders and interpolation only; reject obvious real-looking assignments.
    assert "CHANGE_ME" not in text
    assert not re.search(r"PASSWORD:\s*'[^$\{][^']+'", text)
    assert not re.search(r'PASSWORD:\s*"[^$\{][^"]+"', text)


def test_host_port_5432_not_published(services: dict) -> None:
    postgres = services["postgres"]
    for port in postgres.get("ports") or []:
        published = str(port.get("published") if isinstance(port, dict) else port)
        assert "5432" != published
        # host side must not be bare 5432
        if isinstance(port, dict):
            assert str(port.get("published")) != "5432"
            assert str(port.get("target")) == "5432"


def test_ports_are_parameterized_and_loopback_default() -> None:
    text = COMPOSE_FILE.read_text(encoding="utf-8")
    for token in (
        "POSTGRES_HOST_PORT",
        "POSTGRES_BI_HOST_PORT",
        "KAFKA_HOST_PORT",
        "KAFKA_CONNECT_HOST_PORT",
        "AIRFLOW_HOST_PORT",
        "MLFLOW_HOST_PORT",
        "SUPERSET_HOST_PORT",
        "GRAFANA_HOST_PORT",
        "HOST_BIND",
        "127.0.0.1",
    ):
        assert token in text


def test_persistent_volumes_declared(compose_config: dict, services: dict) -> None:
    volumes = set((compose_config.get("volumes") or {}).keys())
    for required in (
        "postgres_data",
        "kafka_data",
        "airflow_logs",
        "mlflow_artifacts",
        "grafana_data",
        "superset_home",
    ):
        assert required in volumes
    # Services reference named volumes
    pg_vols = services["postgres"].get("volumes") or []
    assert any("postgres_data" in json.dumps(v) for v in pg_vols)


def test_volume_mount_sources_exist(services: dict) -> None:
    for name, svc in services.items():
        for vol in svc.get("volumes") or []:
            if not isinstance(vol, dict):
                continue
            if vol.get("type") != "bind":
                continue
            source = Path(vol["source"])
            # Compose resolves to absolute paths
            assert source.exists(), f"{name} bind source missing: {source}"


def test_bi_env_compatibility_in_env_example() -> None:
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    for key in BI_ENV_NAMES:
        assert key in text
    assert "SMARTCOMMERCE_BI_DB_PORT=5434" in text


def test_mlflow_tracking_configuration(services: dict) -> None:
    mlflow = services["mlflow"]
    assert "5000" in json.dumps(mlflow.get("ports"))
    env = mlflow.get("environment") or {}
    # After interpolation env values are concrete; keys must exist in compose source.
    text = COMPOSE_FILE.read_text(encoding="utf-8")
    assert "MLFLOW_BACKEND_STORE_URI" in text
    assert "mlflow_artifacts" in json.dumps(mlflow.get("volumes"))
    assert env or "MLFLOW_BACKEND_STORE_URI" in text


def test_database_separation_in_env_example() -> None:
    text = ENV_EXAMPLE.read_text(encoding="utf-8")
    for db in (
        "POSTGRES_SOURCE_DB",
        "POSTGRES_BI_DB",
        "POSTGRES_AIRFLOW_DB",
        "POSTGRES_MLFLOW_DB",
        "POSTGRES_SUPERSET_DB",
    ):
        assert db in text
    assert "smartcommerce_bi" in text
    assert "smartcommerce_airflow" in text
    assert "smartcommerce_mlflow" in text


def test_delta_paths_not_duplicated_as_named_volumes(compose_config: dict) -> None:
    volumes = compose_config.get("volumes") or {}
    for forbidden in ("delta", "bronze", "silver", "gold", "checkpoints"):
        assert forbidden not in volumes


def test_no_destructive_init_commands() -> None:
    script_roots = [
        ROOT / "docker-compose.yml",
        ROOT / "mlops" / "infrastructure" / "scripts",
        ROOT / "mlops" / "infrastructure" / "superset",
    ]
    docker_patterns = (
        r"down\s+-v",
        r"docker\s+volume\s+rm",
        r"docker\s+system\s+prune",
        r"09_lambda_demo",
    )
    for root in script_roots:
        paths = [root] if root.is_file() else list(root.rglob("*"))
        for path in paths:
            if not path.is_file() or path.suffix not in {".yml", ".yaml", ".sh", ".py"}:
                continue
            text = path.read_text(encoding="utf-8")
            # Allow documentation sentences that mention forbidden commands.
            if path.name.endswith(".md"):
                continue
            for pat in docker_patterns:
                assert re.search(pat, text, flags=re.IGNORECASE) is None, (
                    f"destructive pattern {pat!r} in {path}"
                )

    for sql in (ROOT / "mlops" / "infrastructure" / "postgres" / "init").glob("*.sql"):
        for line in sql.read_text(encoding="utf-8").splitlines():
            stripped = line.strip().upper()
            if stripped.startswith("--"):
                continue
            assert not stripped.startswith("DROP "), f"DROP in {sql}: {line}"
            assert not stripped.startswith("TRUNCATE "), f"TRUNCATE in {sql}: {line}"


def test_metrics_file_protected_and_readonly_mount(services: dict) -> None:
    assert METRICS.is_file()
    airflow = services["airflow-scheduler"]
    mounts = json.dumps(airflow.get("volumes") or [])
    assert "pipeline_metrics.json" in mounts
    # read_only true on the metrics bind
    found_ro = False
    for vol in airflow.get("volumes") or []:
        if isinstance(vol, dict) and "pipeline_metrics.json" in str(vol.get("source")):
            assert vol.get("read_only") is True
            found_ro = True
    assert found_ro


def test_gitignore_protects_env_allows_example() -> None:
    gi = (ROOT / ".gitignore").read_text(encoding="utf-8")
    assert ".env" in gi
    assert "!.env.example" in gi


def test_validate_compose_script_exists_and_runs() -> None:
    script = ROOT / "mlops" / "infrastructure" / "scripts" / "validate_compose.sh"
    assert script.is_file()
    proc = subprocess.run(
        ["bash", str(script)],
        cwd=str(ROOT),
        text=True,
        capture_output=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr[-2000:]
    assert "pull" not in proc.stdout.lower()
    assert "STATIC VALIDATED" in proc.stdout or "validate_compose.sh completed" in proc.stdout


def test_runtime_dockerfile_is_recipe_only() -> None:
    df = ROOT / "mlops" / "infrastructure" / "Dockerfile.runtime"
    assert df.is_file()
    text = df.read_text(encoding="utf-8")
    assert "BUILD PENDING" in text
    assert "python3.11" in text.lower() or "python3.11" in text
    assert "openjdk-17" in text
    assert "requirements-spark.txt" in text


def test_quiet_config_per_profile() -> None:
    for profile in sorted(EXPECTED_PROFILES):
        proc = _run_compose("--profile", profile, "config", "--quiet")
        assert proc.returncode == 0, f"profile {profile} failed: {proc.stderr[-500:]}"
