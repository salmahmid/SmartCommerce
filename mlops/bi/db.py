"""PostgreSQL connection helpers for the BI restitution database.

Connection parameters are distinct from Salma's Kafka JDBC source stack.
The driver is imported lazily so dry-run and unit tests work without psycopg.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


BI_HOST_ENV = "SMARTCOMMERCE_BI_DB_HOST"
BI_PORT_ENV = "SMARTCOMMERCE_BI_DB_PORT"
BI_NAME_ENV = "SMARTCOMMERCE_BI_DB_NAME"
BI_USER_ENV = "SMARTCOMMERCE_BI_DB_USER"
BI_PASSWORD_ENV = "SMARTCOMMERCE_BI_DB_PASSWORD"

DEFAULT_HOST = "localhost"
DEFAULT_PORT = 5434
CONNECT_TIMEOUT_SECONDS = 10


class BiDatabaseConfigError(ValueError):
    """Raised when required BI database settings are missing or invalid."""


class BiDriverMissingError(RuntimeError):
    """Raised when psycopg is not installed in the environment."""


@dataclass(frozen=True)
class BiDatabaseSettings:
    host: str
    port: int
    dbname: str
    user: str
    password: str
    connect_timeout: int = CONNECT_TIMEOUT_SECONDS

    def redacted(self) -> dict[str, Any]:
        """Return connection metadata safe for logs (no password, no URI)."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.dbname,
            "user": self.user,
            "password": "***",
            "connect_timeout": self.connect_timeout,
        }


def load_bi_settings(environ: dict[str, str] | None = None) -> BiDatabaseSettings:
    """Load BI database settings from environment variables.

    Defaults: host=localhost, port=5434.
    Password has no default. Name and user are required for a real connection.
    """
    env = os.environ if environ is None else environ
    host = env.get(BI_HOST_ENV, DEFAULT_HOST).strip() or DEFAULT_HOST
    port_raw = env.get(BI_PORT_ENV, str(DEFAULT_PORT)).strip() or str(DEFAULT_PORT)
    dbname = (env.get(BI_NAME_ENV) or "").strip()
    user = (env.get(BI_USER_ENV) or "").strip()
    password = env.get(BI_PASSWORD_ENV)

    missing: list[str] = []
    if not dbname:
        missing.append(BI_NAME_ENV)
    if not user:
        missing.append(BI_USER_ENV)
    if password is None or password == "":
        missing.append(BI_PASSWORD_ENV)
    if missing:
        raise BiDatabaseConfigError(
            "Missing required BI database settings: " + ", ".join(missing)
        )

    try:
        port = int(port_raw)
    except ValueError as exc:
        raise BiDatabaseConfigError(
            f"{BI_PORT_ENV} must be an integer, got {port_raw!r}"
        ) from exc
    if port <= 0 or port > 65535:
        raise BiDatabaseConfigError(f"{BI_PORT_ENV} out of range: {port}")

    return BiDatabaseSettings(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
    )


def require_psycopg():
    """Import psycopg lazily. Proposed dependency: psycopg[binary] >= 3."""
    try:
        import psycopg
    except ImportError as exc:
        raise BiDriverMissingError(
            "psycopg (v3) is not installed. Dry-run validation does not need it. "
            "Real PostgreSQL publication requires installing psycopg after "
            "collective version validation. Do not confuse with Salma JDBC settings."
        ) from exc
    return psycopg


def connect_bi(settings: BiDatabaseSettings | None = None):
    """Open a BI database connection. Never log the password or a secret URI."""
    cfg = settings if settings is not None else load_bi_settings()
    psycopg = require_psycopg()
    return psycopg.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.dbname,
        user=cfg.user,
        password=cfg.password,
        connect_timeout=cfg.connect_timeout,
        autocommit=False,
    )
