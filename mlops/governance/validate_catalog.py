"""Validate SmartCommerce governance catalog offline."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

from mlops.governance.definitions import CLASSIFICATIONS, OWNERS, STATUSES

PACKAGE_DIR = Path(__file__).resolve().parent
REPO_ROOT = PACKAGE_DIR.parents[1]

SECRET_PATTERNS = (
    re.compile(r"password\s*=\s*['\"][^'\"]+['\"]", re.I),
    re.compile(r"BEGIN (RSA |OPENSSH )?PRIVATE KEY"),
    re.compile(r"postgres://[^:]+:[^@]+@"),
)

# Heuristic: long numeric customer-like IDs in catalog text are forbidden samples.
CUSTOMER_SAMPLE = re.compile(r"\bCustomer ID\b.*\b\d{5,}\b", re.I)


class CatalogValidationError(ValueError):
    """Raised when catalog validation fails."""


def load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        raise CatalogValidationError(f"missing {path}")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise CatalogValidationError(f"{path.name} must be an object")
    return payload


def _detect_cycle(edges: list[tuple[str, str]]) -> list[str] | None:
    graph: dict[str, list[str]] = defaultdict(list)
    for a, b in edges:
        graph[a].append(b)
    visiting: set[str] = set()
    visited: set[str] = set()
    stack: list[str] = []

    def dfs(node: str) -> list[str] | None:
        visiting.add(node)
        stack.append(node)
        for nxt in graph.get(node, []):
            if nxt in visiting:
                i = stack.index(nxt)
                return stack[i:] + [nxt]
            if nxt not in visited:
                found = dfs(nxt)
                if found:
                    return found
        visiting.remove(node)
        stack.pop()
        visited.add(node)
        return None

    for node in list(graph):
        if node not in visited:
            found = dfs(node)
            if found:
                return found
    return None


def validate_bundle(root: Path = PACKAGE_DIR) -> dict[str, Any]:
    catalog = load_json(root / "catalog.json")
    lineage = load_json(root / "lineage.json")
    classification = load_json(root / "data_classification.json")
    ownership = load_json(root / "ownership.json")

    assets = catalog.get("assets") or []
    if not isinstance(assets, list) or not assets:
        raise CatalogValidationError("catalog.assets must be a non-empty list")

    errors: list[str] = []
    ids = [a.get("asset_id") for a in assets]
    if len(ids) != len(set(ids)):
        errors.append("duplicate asset_id values")

    asset_map = {a["asset_id"]: a for a in assets if "asset_id" in a}
    column_count = 0
    for asset in assets:
        for key in ("asset_id", "name", "asset_type", "technology", "layer", "owner", "status"):
            if key not in asset:
                errors.append(f"asset missing {key}: {asset.get('asset_id')}")
        if asset.get("status") not in STATUSES:
            errors.append(f"invalid status for {asset.get('asset_id')}: {asset.get('status')}")
        if asset.get("classification") not in CLASSIFICATIONS:
            errors.append(
                f"invalid classification for {asset.get('asset_id')}: {asset.get('classification')}"
            )
        if asset.get("owner") not in OWNERS:
            errors.append(f"invalid owner for {asset.get('asset_id')}: {asset.get('owner')}")
        cols = asset.get("columns") or []
        column_count += len(cols)
        for col in cols:
            if col.get("classification") not in CLASSIFICATIONS:
                errors.append(f"bad column classification on {asset.get('asset_id')}.{col.get('name')}")
            if col.get("name") in {"Customer ID", "customer_id"}:
                if not col.get("classification") == "CONFIDENTIAL":
                    errors.append("customer identifier must be CONFIDENTIAL")
                if not asset.get("contains_personal_data") and asset.get("layer") in {
                    "source",
                    "bronze",
                    "silver",
                    "gold",
                }:
                    errors.append(f"{asset.get('asset_id')} should mark contains_personal_data")

        for rel in asset.get("evidence_reference") or []:
            # skip delta_log directories that exist; allow docs/code paths
            path = REPO_ROOT / rel
            if rel.endswith("/"):
                continue
            # references may be directories
            if not path.exists():
                # allow trailing module dirs
                if not (REPO_ROOT / rel.rstrip("/")).exists():
                    errors.append(f"missing evidence_reference {rel} for {asset.get('asset_id')}")

        for up in asset.get("upstream_assets") or []:
            if up not in asset_map:
                errors.append(f"orphan upstream {up} on {asset.get('asset_id')}")
        for down in asset.get("downstream_assets") or []:
            if down not in asset_map:
                errors.append(f"orphan downstream {down} on {asset.get('asset_id')}")

    edges = lineage.get("edges") or []
    transform_edges: list[tuple[str, str]] = []
    for edge in edges:
        for key in (
            "source_asset_id",
            "target_asset_id",
            "transformation",
            "responsible_member",
            "implementation_reference",
            "validation_status",
        ):
            if key not in edge:
                errors.append(f"lineage edge missing {key}")
        if edge.get("source_asset_id") not in asset_map:
            errors.append(f"lineage source missing: {edge.get('source_asset_id')}")
        if edge.get("target_asset_id") not in asset_map:
            errors.append(f"lineage target missing: {edge.get('target_asset_id')}")
        if edge.get("relation_kind", "transformation") == "transformation":
            transform_edges.append((edge["source_asset_id"], edge["target_asset_id"]))

    cycle = _detect_cycle(transform_edges)
    if cycle:
        errors.append("transformation lineage cycle: " + " -> ".join(cycle))

    # Required path checks
    edge_pairs = {(e["source_asset_id"], e["target_asset_id"]) for e in edges}
    required_pairs = [
        ("src.online_retail_ii_xlsx", "lake.bronze_batch"),
        ("src.kafka_topic_transactions_raw", "lake.bronze_stream"),
        ("lake.bronze_batch", "lake.silver_accepted"),
        ("lake.bronze_stream", "lake.silver_accepted"),
        ("lake.silver_accepted", "lake.gold_fact_order_line"),
        ("lake.gold_fact_order_line", "analytics.cube"),
        ("analytics.cube", "bi.sales_cube"),
        ("ml.pred.random_forest", "bi.ml_predictions"),
        ("ml.final_model", "bi.next_day_forecast"),
        ("ops.pipeline_metrics", "grafana.dashboard.pipeline_quality"),
        ("ops.streaming_health", "grafana.dashboard.streaming_ops"),
    ]
    for pair in required_pairs:
        if pair not in edge_pairs:
            errors.append(f"missing required lineage edge {pair}")

    # Benchmark vs final separation
    if "ml.final_model" not in asset_map or "ml.pred.random_forest" not in asset_map:
        errors.append("benchmark/final ML assets missing")

    blob = json.dumps(catalog) + json.dumps(lineage)
    for pat in SECRET_PATTERNS:
        if pat.search(blob):
            errors.append(f"secret-like pattern detected: {pat.pattern}")
    if CUSTOMER_SAMPLE.search(blob):
        errors.append("possible real Customer ID sample embedded in catalog")

    if "Customer ID" not in classification.get("notes", [""])[0] and not any(
        "Customer ID" in n for n in classification.get("notes", [])
    ):
        # notes must mention Customer ID treatment
        if not any("Customer ID" in n or "customer_id" in n for n in classification.get("notes", [])):
            errors.append("classification notes must address Customer ID")

    if set(ownership.get("members", {})) != {"salma", "soumia", "amal"}:
        errors.append("ownership members must include salma, soumia, amal")

    # SQL proposal checks
    sql_path = root / "security" / "proposed_roles.sql"
    if sql_path.is_file():
        sql = sql_path.read_text(encoding="utf-8")
        active_sql_lines = [
            line
            for line in sql.splitlines()
            if line.strip() and not line.strip().startswith("--")
        ]
        active_sql = "\n".join(active_sql_lines)
        if re.search(r"\bDROP\s+DATABASE\b", active_sql, re.I):
            errors.append("proposed_roles.sql must not DROP DATABASE")
        if re.search(r"PASSWORD\s+'[^']+'", active_sql, re.I):
            errors.append("proposed_roles.sql must not hard-code passwords")
        if re.search(r"\bSUPERUSER\b", active_sql, re.I):
            errors.append("proposed_roles.sql must not create SUPERUSER")
        for line in active_sql_lines:
            if re.search(r"GRANT\s+.*\bpublic\.raw\b", line, re.I):
                lower = line.lower()
                if "bi_superset_reader" in lower or "bi_grafana_reader" in lower:
                    errors.append("readers must not receive GRANT on public.raw")

    if errors:
        raise CatalogValidationError(";\n".join(errors))

    layers = Counter(a.get("layer") for a in assets)
    owners = Counter(a.get("owner") for a in assets)
    classes = Counter(a.get("classification") for a in assets)
    statuses = Counter(a.get("status") for a in assets)

    threats_path = root / "security" / "threat_model_entries.json"
    threat_count = 0
    if threats_path.is_file():
        threat_count = len(load_json(threats_path).get("threats") or [])

    roles_count = 0
    if sql_path.is_file():
        roles_count = len(re.findall(r"(?i)CREATE\s+ROLE\s+\w+", sql_path.read_text(encoding="utf-8")))

    return {
        "status": "DRY-RUN VALIDATED",
        "network": False,
        "spark": False,
        "assets": len(assets),
        "columns_documented": column_count,
        "lineage_edges": len(edges),
        "transformation_edges": len(transform_edges),
        "assets_by_layer": dict(layers),
        "assets_by_owner": dict(owners),
        "assets_by_classification": dict(classes),
        "assets_by_status": dict(statuses),
        "threats_identified": threat_count,
        "roles_proposed": roles_count,
        "invalid_references": [],
        "classification_categories": list(classification.get("categories", {}).keys()),
        "ownership_members": list(ownership.get("members", {}).keys()),
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--root", type=Path, default=PACKAGE_DIR)
    args = parser.parse_args(argv)
    if not args.dry_run:
        print("ERROR: use --dry-run", file=sys.stderr)
        return 2
    try:
        report = validate_bundle(args.root)
    except CatalogValidationError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
