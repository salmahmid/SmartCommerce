"""Render a self-contained local HTML catalog (no CDN, no fetch)."""

from __future__ import annotations

import argparse
import html
import json
import sys
from pathlib import Path
from typing import Any

from mlops.governance.validate_catalog import CatalogValidationError, validate_bundle

PACKAGE_DIR = Path(__file__).resolve().parent


def _esc(value: Any) -> str:
    return html.escape("" if value is None else str(value), quote=True)


def render_html(catalog: dict[str, Any], lineage: dict[str, Any], ownership: dict[str, Any]) -> str:
    assets = catalog.get("assets") or []
    edges = lineage.get("edges") or []
    payload = {
        "assets": assets,
        "edges": edges,
        "members": ownership.get("members") or {},
        "notes": catalog.get("notes") or [],
    }
    embedded = json.dumps(payload, ensure_ascii=False)
    # Prevent </script> breakouts in JSON text
    embedded = embedded.replace("<", "\\u003c").replace(">", "\\u003e").replace("</", "<\\/")

    rows = []
    for asset in assets:
        rows.append(
            "<tr data-name=\"{name}\" data-tech=\"{tech}\" data-layer=\"{layer}\" "
            "data-owner=\"{owner}\" data-class=\"{klass}\" data-status=\"{status}\" "
            "data-id=\"{aid}\">"
            "<td>{aid}</td><td>{name}</td><td>{tech}</td><td>{layer}</td>"
            "<td>{owner}</td><td>{klass}</td><td>{status}</td>"
            "</tr>".format(
                aid=_esc(asset.get("asset_id")),
                name=_esc(asset.get("name")),
                tech=_esc(asset.get("technology")),
                layer=_esc(asset.get("layer")),
                owner=_esc(asset.get("owner")),
                klass=_esc(asset.get("classification")),
                status=_esc(asset.get("status")),
            )
        )

    edge_rows = []
    for edge in edges:
        edge_rows.append(
            "<li><code>{src}</code> → <code>{tgt}</code> "
            "({kind}: {transf}) [{member}]</li>".format(
                src=_esc(edge.get("source_asset_id")),
                tgt=_esc(edge.get("target_asset_id")),
                kind=_esc(edge.get("relation_kind", "transformation")),
                transf=_esc(edge.get("transformation")),
                member=_esc(edge.get("responsible_member")),
            )
        )

    return f"""<!DOCTYPE html>
<html lang="fr">
<head>
  <meta charset="utf-8"/>
  <meta name="viewport" content="width=device-width, initial-scale=1"/>
  <title>SmartCommerce Data Catalog</title>
  <style>
    :root {{
      --bg: #f4f7f5;
      --ink: #14231c;
      --accent: #1f6f54;
      --card: #ffffff;
      --line: #d5e0da;
      --muted: #5b6b63;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0; font-family: "Segoe UI", "Trebuchet MS", sans-serif;
      color: var(--ink); background:
        radial-gradient(circle at top left, #dceee4 0, transparent 40%),
        linear-gradient(180deg, #eef5f1, var(--bg));
    }}
    header {{
      padding: 2rem 1.5rem 1rem; border-bottom: 1px solid var(--line);
      background: rgba(255,255,255,.7); backdrop-filter: blur(4px);
    }}
    h1 {{ margin: 0 0 .4rem; font-size: 1.9rem; letter-spacing: .02em; color: var(--accent); }}
    .sub {{ color: var(--muted); max-width: 60rem; }}
    main {{ display: grid; gap: 1rem; padding: 1rem 1.5rem 2rem; }}
    .stats {{ display: flex; flex-wrap: wrap; gap: .6rem; }}
    .chip {{
      background: var(--card); border: 1px solid var(--line); border-radius: 999px;
      padding: .35rem .8rem; font-size: .9rem;
    }}
    .panel {{
      background: var(--card); border: 1px solid var(--line); border-radius: 12px;
      padding: 1rem; box-shadow: 0 8px 24px rgba(20,35,28,.04);
    }}
    .filters {{ display: grid; grid-template-columns: repeat(auto-fit,minmax(140px,1fr)); gap: .6rem; }}
    input, select {{
      width: 100%; padding: .55rem .65rem; border: 1px solid var(--line);
      border-radius: 8px; background: #fff; color: var(--ink);
    }}
    table {{ width: 100%; border-collapse: collapse; font-size: .92rem; }}
    th, td {{ text-align: left; padding: .45rem .4rem; border-bottom: 1px solid var(--line); vertical-align: top; }}
    th {{ color: var(--muted); font-weight: 600; }}
    tr:hover {{ background: #f3faf6; cursor: pointer; }}
    #detail {{ white-space: pre-wrap; font-family: ui-monospace, Consolas, monospace; font-size: .85rem; }}
    .lineage {{ columns: 1; }}
    @media (min-width: 960px) {{ .lineage {{ columns: 2; }} }}
    code {{ background: #e8f3ec; padding: .1rem .3rem; border-radius: 4px; }}
    footer {{ padding: 1rem 1.5rem 2rem; color: var(--muted); font-size: .85rem; }}
  </style>
</head>
<body>
  <header>
    <h1>SmartCommerce Data Catalog</h1>
    <p class="sub">Catalogue local de métadonnées, lineage et gouvernance (Amal).
    Aucune donnée client individuelle. Généré hors-ligne — rendu navigateur non certifié dans cette session.</p>
    <div class="stats" id="stats"></div>
  </header>
  <main>
    <section class="panel">
      <h2>Filtres</h2>
      <div class="filters">
        <input id="q" type="search" placeholder="Recherche nom / description / id"/>
        <select id="f-tech"><option value="">Technologie</option></select>
        <select id="f-layer"><option value="">Couche</option></select>
        <select id="f-owner"><option value="">Owner</option></select>
        <select id="f-class"><option value="">Classification</option></select>
        <select id="f-status"><option value="">Statut</option></select>
      </div>
    </section>
    <section class="panel">
      <h2>Assets</h2>
      <div style="overflow:auto">
        <table>
          <thead><tr><th>ID</th><th>Nom</th><th>Tech</th><th>Couche</th><th>Owner</th><th>Classe</th><th>Statut</th></tr></thead>
          <tbody id="rows">
            {''.join(rows)}
          </tbody>
        </table>
      </div>
    </section>
    <section class="panel">
      <h2>Détail asset</h2>
      <div id="detail">Sélectionnez une ligne.</div>
    </section>
    <section class="panel">
      <h2>Lineage</h2>
      <ul class="lineage" id="lineage">{''.join(edge_rows)}</ul>
    </section>
  </main>
  <footer>
    SmartCommerce EMSI — gouvernance légère sans OpenMetadata/Atlas.
    Références projet sous <code>mlops/governance/</code>.
  </footer>
  <script>
  const DATA = {embedded};
  function uniq(values) {{
    return Array.from(new Set(values.filter(Boolean))).sort();
  }}
  function fillSelect(id, values) {{
    const el = document.getElementById(id);
    values.forEach(v => {{
      const o = document.createElement('option');
      o.value = v; o.textContent = v; el.appendChild(o);
    }});
  }}
  fillSelect('f-tech', uniq(DATA.assets.map(a => a.technology)));
  fillSelect('f-layer', uniq(DATA.assets.map(a => a.layer)));
  fillSelect('f-owner', uniq(DATA.assets.map(a => a.owner)));
  fillSelect('f-class', uniq(DATA.assets.map(a => a.classification)));
  fillSelect('f-status', uniq(DATA.assets.map(a => a.status)));
  document.getElementById('stats').innerHTML = [
    '<span class="chip">Assets: ' + DATA.assets.length + '</span>',
    '<span class="chip">Relations: ' + DATA.edges.length + '</span>',
    '<span class="chip">Owners: ' + Object.keys(DATA.members).length + '</span>'
  ].join('');

  function applyFilters() {{
    const q = document.getElementById('q').value.toLowerCase();
    const tech = document.getElementById('f-tech').value;
    const layer = document.getElementById('f-layer').value;
    const owner = document.getElementById('f-owner').value;
    const klass = document.getElementById('f-class').value;
    const status = document.getElementById('f-status').value;
    document.querySelectorAll('#rows tr').forEach(tr => {{
      const hay = (tr.dataset.name + ' ' + tr.dataset.id).toLowerCase();
      const asset = DATA.assets.find(a => a.asset_id === tr.dataset.id);
      const desc = ((asset && asset.description) || '').toLowerCase();
      const ok =
        (!q || hay.includes(q) || desc.includes(q)) &&
        (!tech || tr.dataset.tech === tech) &&
        (!layer || tr.dataset.layer === layer) &&
        (!owner || tr.dataset.owner === owner) &&
        (!klass || tr.dataset.class === klass) &&
        (!status || tr.dataset.status === status);
      tr.style.display = ok ? '' : 'none';
    }});
  }}
  ['q','f-tech','f-layer','f-owner','f-class','f-status'].forEach(id => {{
    document.getElementById(id).addEventListener('input', applyFilters);
    document.getElementById(id).addEventListener('change', applyFilters);
  }});

  function showDetail(id) {{
    const asset = DATA.assets.find(a => a.asset_id === id);
    if (!asset) return;
    const upstream = DATA.edges.filter(e => e.target_asset_id === id);
    const downstream = DATA.edges.filter(e => e.source_asset_id === id);
    const cols = (asset.columns || []).map(c =>
      `- ${{c.name}} (${{c.type}}): ${{c.description}} [${{c.classification}}]`
    ).join('\\n');
    const text = [
      'ID: ' + asset.asset_id,
      'Name: ' + asset.name,
      'Description: ' + (asset.description || ''),
      'Technology: ' + asset.technology,
      'Layer: ' + asset.layer,
      'Owner: ' + asset.owner,
      'Status: ' + asset.status,
      'Classification: ' + asset.classification,
      'Contains personal data flag: ' + asset.contains_personal_data,
      'Grain: ' + (asset.grain || 'n/a'),
      'Logical key: ' + (asset.logical_key || 'n/a'),
      'Primary key: ' + (asset.primary_key || 'n/a'),
      'Location: ' + (asset.location || 'n/a'),
      'Materialization: ' + (asset.materialization || 'n/a'),
      'Evidence: ' + ((asset.evidence_reference || []).join(', ') || 'n/a'),
      '',
      'Columns:',
      cols || '(none documented)',
      '',
      'Upstream relations:',
      upstream.map(e => e.source_asset_id + ' — ' + e.transformation).join('\\n') || '(none)',
      '',
      'Downstream relations:',
      downstream.map(e => e.target_asset_id + ' — ' + e.transformation).join('\\n') || '(none)'
    ].join('\\n');
    document.getElementById('detail').textContent = text;
  }}
  document.querySelectorAll('#rows tr').forEach(tr => {{
    tr.addEventListener('click', () => showDetail(tr.dataset.id));
  }});
  </script>
</body>
</html>
"""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=PACKAGE_DIR / "ui" / "index.html",
    )
    parser.add_argument("--skip-validate", action="store_true")
    args = parser.parse_args(argv)
    try:
        if not args.skip_validate:
            validate_bundle(PACKAGE_DIR)
        catalog = json.loads((PACKAGE_DIR / "catalog.json").read_text(encoding="utf-8"))
        lineage = json.loads((PACKAGE_DIR / "lineage.json").read_text(encoding="utf-8"))
        ownership = json.loads((PACKAGE_DIR / "ownership.json").read_text(encoding="utf-8"))
        html_doc = render_html(catalog, lineage, ownership)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(html_doc, encoding="utf-8")
        print(
            json.dumps(
                {
                    "status": "rendered",
                    "output": str(args.output),
                    "bytes": args.output.stat().st_size,
                    "open_hint": f"file://{args.output.resolve()}",
                },
                indent=2,
            )
        )
        return 0
    except (CatalogValidationError, OSError, json.JSONDecodeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
