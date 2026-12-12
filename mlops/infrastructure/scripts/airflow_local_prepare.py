#!/usr/bin/env python3
"""Prepare local Airflow 3 home without printing secrets."""

from __future__ import annotations

import os
import secrets
import stat
import sys
from pathlib import Path
from urllib.parse import quote_plus

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))

from mlops.orchestration.compose_env import ComposeEnvError, parse_compose_env, require_keys

AIRFLOW_HOME = Path(
    os.environ.get(
        "AIRFLOW_HOME",
        str(Path.home() / ".local" / "share" / "smartcommerce-airflow"),
    )
)


def _resolve_java_home() -> str:
    """Return a JAVA_HOME whose bin/java exists. Does not print secrets."""
    candidates = [
        os.environ.get("JAVA_HOME", "").strip(),
        "/usr/lib/jvm/java-17-openjdk-amd64",
        "/usr/lib/jvm/java-17-openjdk-arm64",
        "/usr/lib/jvm/java-17-openjdk",
    ]
    for candidate in candidates:
        if candidate and (Path(candidate) / "bin" / "java").is_file():
            return candidate
    return candidates[1]


def _write_private(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    path.chmod(stat.S_IRUSR | stat.S_IWUSR)


def main() -> int:
    env_path = ROOT / ".env"
    try:
        values = parse_compose_env(env_path)
        require_keys(
            values,
            (
                "POSTGRES_AIRFLOW_USER",
                "POSTGRES_AIRFLOW_PASSWORD",
                "POSTGRES_AIRFLOW_DB",
                "AIRFLOW_ADMIN_USERNAME",
                "AIRFLOW_ADMIN_PASSWORD",
                "AIRFLOW__CORE__FERNET_KEY",
            ),
        )
    except ComposeEnvError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    AIRFLOW_HOME.mkdir(parents=True, exist_ok=True)
    (AIRFLOW_HOME / "logs").mkdir(exist_ok=True)
    (AIRFLOW_HOME / "run").mkdir(exist_ok=True)

    generated = AIRFLOW_HOME / "generated.env"
    existing: dict[str, str] = {}
    if generated.is_file():
        existing = parse_compose_env(generated)

    jwt = existing.get("AIRFLOW__API_AUTH__JWT_SECRET") or secrets.token_urlsafe(48)
    api_secret = (
        values.get("AIRFLOW__API__SECRET_KEY")
        or values.get("AIRFLOW__WEBSERVER__SECRET_KEY")
        or existing.get("AIRFLOW__API__SECRET_KEY")
        or secrets.token_urlsafe(48)
    )
    user = values["POSTGRES_AIRFLOW_USER"]
    password = values["POSTGRES_AIRFLOW_PASSWORD"]
    database = values["POSTGRES_AIRFLOW_DB"]
    uri = (
        "postgresql+psycopg2://"
        f"{quote_plus(user)}:{quote_plus(password)}"
        f"@127.0.0.1:5433/{quote_plus(database)}"
    )

    spark_py = os.environ.get(
        "SMARTCOMMERCE_SPARK_PYTHON",
        str(ROOT / ".venv" / "bin" / "python"),
    )
    publish_py = os.environ.get(
        "SMARTCOMMERCE_PUBLISH_PYTHON",
        str(Path.home() / ".venvs" / "smartcommerce-mlops-publish" / "bin" / "python"),
    )
    airflow_py = os.environ.get(
        "SMARTCOMMERCE_AIRFLOW_PYTHON",
        str(Path.home() / ".venvs" / "smartcommerce-airflow" / "bin" / "python"),
    )
    java_home = _resolve_java_home()

    lines = [
        f"AIRFLOW_HOME={AIRFLOW_HOME}",
        "AIRFLOW__CORE__EXECUTOR=LocalExecutor",
        "AIRFLOW__CORE__LOAD_EXAMPLES=False",
        f"AIRFLOW__CORE__DAGS_FOLDER={ROOT / 'mlops' / 'airflow' / 'dags'}",
        "AIRFLOW__CORE__PARALLELISM=2",
        "AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1",
        "AIRFLOW__CORE__MAX_ACTIVE_RUNS_PER_DAG=1",
        "AIRFLOW__CORE__AUTH_MANAGER=airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        f"AIRFLOW__CORE__FERNET_KEY={values['AIRFLOW__CORE__FERNET_KEY']}",
        f"AIRFLOW__DATABASE__SQL_ALCHEMY_CONN={uri}",
        "AIRFLOW__API__HOST=127.0.0.1",
        "AIRFLOW__API__PORT=8080",
        f"AIRFLOW__API__SECRET_KEY={api_secret}",
        f"AIRFLOW__API_AUTH__JWT_SECRET={jwt}",
        "AIRFLOW__WEBSERVER__EXPOSE_CONFIG=False",
        f"SMARTCOMMERCE_ROOT={ROOT}",
        f"SMARTCOMMERCE_SPARK_PYTHON={spark_py}",
        f"SMARTCOMMERCE_PUBLISH_PYTHON={publish_py}",
        f"SMARTCOMMERCE_AIRFLOW_PYTHON={airflow_py}",
        f"JAVA_HOME={java_home}",
        f"PYTHONPATH={ROOT}",
        f"AIRFLOW_ADMIN_USERNAME={values['AIRFLOW_ADMIN_USERNAME']}",
        f"AIRFLOW_ADMIN_PASSWORD={values['AIRFLOW_ADMIN_PASSWORD']}",
        f"AIRFLOW_ADMIN_EMAIL={values.get('AIRFLOW_ADMIN_EMAIL', 'admin@example.invalid')}",
    ]
    for key in (
        "SMARTCOMMERCE_BI_DB_HOST",
        "SMARTCOMMERCE_BI_DB_PORT",
        "SMARTCOMMERCE_BI_DB_NAME",
        "SMARTCOMMERCE_BI_DB_USER",
        "SMARTCOMMERCE_BI_DB_PASSWORD",
        "SMARTCOMMERCE_BI_DB_SSLMODE",
        "MLFLOW_TRACKING_URI",
    ):
        if values.get(key):
            lines.append(f"{key}={values[key]}")
    _write_private(generated, "\n".join(lines) + "\n")

    local_doc = AIRFLOW_HOME / "amal.local.env"
    if not local_doc.exists():
        _write_private(
            local_doc,
            "\n".join(
                [
                    "# Local non-versioned paths for this workstation.",
                    f"SMARTCOMMERCE_ROOT={ROOT}",
                    f"SMARTCOMMERCE_SPARK_PYTHON={spark_py}",
                    f"SMARTCOMMERCE_PUBLISH_PYTHON={publish_py}",
                    f"SMARTCOMMERCE_AIRFLOW_PYTHON={airflow_py}",
                    f"AIRFLOW_HOME={AIRFLOW_HOME}",
                    f"JAVA_HOME={java_home}",
                    "",
                ]
            ),
        )
    print(f"prepared_airflow_home={AIRFLOW_HOME}")
    print("generated_env=written")
    print("sqlalchemy_host=127.0.0.1")
    print("sqlalchemy_port=5433")
    print(f"sqlalchemy_db={database}")
    print("secrets=not_printed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
