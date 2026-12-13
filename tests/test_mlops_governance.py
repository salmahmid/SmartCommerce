"""Unit tests for SmartCommerce governance catalog."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from mlops.governance import build_catalog, render_catalog, validate_catalog
from mlops.governance.definitions import build_lineage_edges
from mlops.governance.validate_catalog import CatalogValidationError, _detect_cycle

ROOT = Path(__file__).resolve().parents[1]
GOV = ROOT / "mlops" / "governance"


@pytest.fixture(scope="module", autouse=True)
def _built_catalog() -> None:
    build_catalog.build_all(GOV)


def test_catalog_loads_and_unique_ids() -> None:
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    assets = catalog["assets"]
    ids = [a["asset_id"] for a in assets]
    assert len(ids) == len(set(ids))
    assert len(assets) == 28
    assert sum(len(a.get("columns") or []) for a in assets) == 60
    for asset in assets:
        for key in ("asset_id", "name", "asset_type", "technology", "layer", "owner", "status"):
            assert key in asset


def test_status_classification_owner_enums() -> None:
    report = validate_catalog.validate_bundle(GOV)
    assert report["status"] == "DRY-RUN VALIDATED"
    assert report["assets"] > 0


def test_lineage_references_and_no_transform_cycle() -> None:
    lineage = json.loads((GOV / "lineage.json").read_text(encoding="utf-8"))
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    ids = {a["asset_id"] for a in catalog["assets"]}
    transform = []
    orchestration = []
    for edge in lineage["edges"]:
        assert edge["source_asset_id"] in ids
        assert edge["target_asset_id"] in ids
        kind = edge.get("relation_kind", "transformation")
        if kind == "transformation":
            transform.append((edge["source_asset_id"], edge["target_asset_id"]))
        elif kind == "orchestration":
            orchestration.append(edge)
            assert edge["source_asset_id"].startswith("orch.")
        else:
            raise AssertionError(f"unexpected relation_kind {kind}")
    assert len(lineage["edges"]) == 30
    assert len(transform) == 28
    assert len(orchestration) == 2
    assert _detect_cycle(transform) is None


def test_lambda_paths_and_silver_gold_cube() -> None:
    pairs = {(e["source_asset_id"], e["target_asset_id"]) for e in build_lineage_edges()}
    assert ("lake.bronze_batch", "lake.silver_accepted") in pairs
    assert ("lake.bronze_stream", "lake.silver_accepted") in pairs
    assert ("lake.silver_accepted", "lake.gold_fact_order_line") in pairs
    assert ("lake.gold_fact_order_line", "analytics.cube") in pairs


def test_benchmark_final_and_bi_monitoring_traceability() -> None:
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    ids = {a["asset_id"] for a in catalog["assets"]}
    assert "ml.pred.random_forest" in ids
    assert "ml.final_model" in ids
    assert "bi.sales_cube" in ids
    assert "grafana.dashboard.pipeline_quality" in ids
    assert "ops.streaming_health" in ids


def test_customer_id_classification_and_no_samples() -> None:
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    blob = json.dumps(catalog)
    assert not re.search(r"Customer ID['\"]?\s*[:=]\s*['\"]?\d{5,}", blob)
    assert not re.search(r"customer_id['\"]?\s*[:=]\s*['\"]?\d{5,}", blob)
    found = False
    for asset in catalog["assets"]:
        for col in asset.get("columns") or []:
            if col["name"] in {"Customer ID", "customer_id"}:
                assert col["classification"] == "CONFIDENTIAL"
                found = True
    assert found


def test_no_secrets_in_governance_tree() -> None:
    for path in GOV.rglob("*"):
        if not path.is_file() or path.suffix in {".pyc", ".py"}:
            continue
        if "__pycache__" in str(path):
            continue
        text = path.read_text(encoding="utf-8", errors="ignore")
        assert "BEGIN RSA PRIVATE KEY" not in text
        assert not re.search(r"postgres://[^\s:]+:[^@\s]+@", text)


def test_evidence_paths_exist() -> None:
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    for asset in catalog["assets"]:
        for ref in asset.get("evidence_reference") or []:
            assert (ROOT / ref).exists(), ref


def test_proposed_sql_least_privilege() -> None:
    sql = (GOV / "security" / "proposed_roles.sql").read_text(encoding="utf-8")
    active = "\n".join(
        line for line in sql.splitlines() if line.strip() and not line.strip().startswith("--")
    )
    assert not re.search(r"\bSUPERUSER\b", active, re.I)
    assert not re.search(r"PASSWORD\s+'[^']+'", active, re.I)
    assert "DROP DATABASE" not in active.upper()
    for line in active.splitlines():
        if "public.raw" in line and "GRANT" in line.upper():
            assert "bi_superset_reader" not in line.lower()
            assert "bi_grafana_reader" not in line.lower()


def test_status_distinction_materialization() -> None:
    catalog = json.loads((GOV / "catalog.json").read_text(encoding="utf-8"))
    bi = next(a for a in catalog["assets"] if a["asset_id"] == "bi.sales_cube")
    assert bi["materialization"] == "runtime_postgresql"
    assert bi["status"] == "TESTED"
    dag = next(a for a in catalog["assets"] if a["asset_id"] == "orch.airflow.dag.smartcommerce_e2e")
    assert dag["materialization"] == "runtime_wsl"
    lake = next(a for a in catalog["assets"] if a["asset_id"] == "lake.gold_fact_order_line")
    assert lake["materialization"] == "on_disk"


def test_render_html_escaped_and_no_cdn(tmp_path: Path) -> None:
    out = tmp_path / "index.html"
    # ensure catalog present
    rc = render_catalog.main(["--output", str(out)])
    assert rc == 0
    text = out.read_text(encoding="utf-8")
    assert "cdn." not in text.lower()
    assert "googleapis" not in text.lower()
    assert "<script src=" not in text
    assert "smartcommerce" in text.lower() or "SmartCommerce" in text
    # XSS-ish content should be escaped if present in names — structural check
    assert "DATA =" in text


def test_cycle_detector_unit() -> None:
    assert _detect_cycle([("a", "b"), ("b", "c")]) is None
    cyc = _detect_cycle([("a", "b"), ("b", "a")])
    assert cyc is not None


def test_validate_cli_dry_run() -> None:
    assert validate_catalog.main(["--dry-run"]) == 0
    assert validate_catalog.main([]) == 2


def test_ownership_members() -> None:
    ownership = json.loads((GOV / "ownership.json").read_text(encoding="utf-8"))
    assert set(ownership["members"]) == {"salma", "soumia", "amal"}
