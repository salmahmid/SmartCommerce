"""Build governance JSON artefacts from definitions (no network, no Spark)."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

from mlops.governance.definitions import (
    CATALOG_SCHEMA_VERSION,
    build_assets,
    build_lineage_edges,
    classification_policy,
    ownership_matrix,
    threat_model_entries,
)

PACKAGE_DIR = Path(__file__).resolve().parent


def build_catalog_document() -> dict[str, Any]:
    assets = build_assets()
    return {
        "schema_version": CATALOG_SCHEMA_VERSION,
        "project": "SmartCommerce",
        "owner_module": "mlops/governance",
        "notes": [
            "Lightweight academic catalog — not OpenMetadata/Atlas.",
            "No individual Customer ID values are stored.",
            "BI/monitoring PostgreSQL objects were materialized and published on Amal WSL for the retained historical runs.",
            "Airflow orchestration edges are not data transformations.",
            "Kafka isolated counts are a demonstration scenario, not historical sales.",
            "Amal topology: Compose services on 127.0.0.1; Airflow 3.4.1 and collector on the WSL host.",
            "Cahier des charges PDF was not found in the project tree (only unrelated venv PDFs).",
        ],
        "assets": assets,
    }


def build_lineage_document() -> dict[str, Any]:
    return {
        "schema_version": "smartcommerce_lineage_v1",
        "notes": [
            "relation_kind=transformation vs orchestration",
            "Airflow does not transform data rows",
            "Lambda historical lake and isolated demo scenario are distinct evidence sets",
        ],
        "edges": build_lineage_edges(),
    }


def write_json(path: Path, payload: dict[str, Any]) -> None:
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def build_all(output_dir: Path | None = None) -> dict[str, Path]:
    root = output_dir or PACKAGE_DIR
    root.mkdir(parents=True, exist_ok=True)
    paths = {
        "catalog": root / "catalog.json",
        "lineage": root / "lineage.json",
        "data_classification": root / "data_classification.json",
        "ownership": root / "ownership.json",
    }
    write_json(paths["catalog"], build_catalog_document())
    write_json(paths["lineage"], build_lineage_document())
    write_json(paths["data_classification"], classification_policy())
    write_json(paths["ownership"], ownership_matrix())
    # side document for risk count in dry-run
    write_json(root / "security" / "threat_model_entries.json", {"threats": threat_model_entries()})
    return paths


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path, default=PACKAGE_DIR)
    args = parser.parse_args(argv)
    paths = build_all(args.output_dir)
    print(json.dumps({k: str(v) for k, v in paths.items()}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
