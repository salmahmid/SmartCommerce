"""Parse a Compose-style env file without printing values.

Does not source the file into the current shell. Preserves quoting.
"""

from __future__ import annotations

from pathlib import Path


class ComposeEnvError(ValueError):
    """Invalid env file."""


def parse_compose_env(path: Path | str) -> dict[str, str]:
    path = Path(path)
    if not path.is_file():
        raise ComposeEnvError(f"env file missing: {path}")
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        if not key:
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        values[key] = value
    return values


def require_keys(values: dict[str, str], names: tuple[str, ...]) -> None:
    missing = [name for name in names if not values.get(name)]
    if missing:
        raise ComposeEnvError("Missing required env keys: " + ", ".join(missing))
