# SmartCommerce — Data Governance (Amal)

Lightweight metadata catalog, lineage, classification, security notes, and privacy notes.

This catalog is a local JSON + HTML deliverable for the academic demonstration. It is not OpenMetadata or Apache Atlas.

| Capability | Status |
| --- | --- |
| Catalog / lineage / ownership JSON | TESTED |
| Local HTML UI | TESTED |
| Unit tests + validator | UNIT TESTED |
| PostgreSQL reader grants | TESTED on Amal WSL (`bi_superset_reader`, `bi_grafana_reader`) |
| RGPD legal applicability | RGPD APPLICABILITY REVIEW PENDING |

## Commands

```bash
cd /home/amald/projects/SmartCommerce
.venv/bin/python -m mlops.governance.build_catalog
.venv/bin/python -m mlops.governance.validate_catalog --dry-run
.venv/bin/python -m mlops.governance.render_catalog --output mlops/governance/ui/index.html
```

Open the catalog from Windows:

```bash
explorer.exe "$(wslpath -w /home/amald/projects/SmartCommerce/mlops/governance/ui/index.html)"
```

HTML is self-contained (CSS/JS embedded) so `file://` works without fetch or CDN.

## Counts

Current catalog: **28 assets**, **60 documented columns**, **30 lineage edges** (28 transformation, 2 orchestration).

Lineage path represented:

Online Retail II → Batch / Kafka → Bronze → Silver → Gold → Analytics / ML → Publication BI / Tracking / Monitoring.

Airflow appears only as orchestration. It does not transform rows.

## Why this approach

Team machines are storage/RAM constrained. A JSON+HTML catalog covers the governance demonstration without another multi-GB platform.

## Limits

- Browser rendering requires Amal's visual check in Windows.
- Cahier des charges PDF not found in the repo (only unrelated venv PDFs).
- No legal RGPD/GDPR compliance claim.
- Customer identifiers are treated as potentially identifying; they are not declared anonymized.
- Reader roles can CONNECT to the source database because default CONNECT remains, but they cannot SELECT `public.raw`.
