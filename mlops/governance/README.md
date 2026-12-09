# SmartCommerce — Data Governance (Amal)

Lightweight metadata catalog, lineage, classification, security proposals, and privacy notes.

**Not** OpenMetadata / Apache Atlas. Academic scope only.

| Capability | Status |
| --- | --- |
| Catalog / lineage / ownership JSON | IMPLEMENTED |
| Local HTML UI | IMPLEMENTED |
| Unit tests + dry-run | UNIT TESTED / DRY-RUN VALIDATED |
| PostgreSQL grants | SECURITY POLICY PROPOSED / PERMISSIONS VALIDATION PENDING |
| RGPD legal applicability | RGPD APPLICABILITY REVIEW PENDING |

## Commands

```bash
source .venv/bin/activate
python -m mlops.governance.build_catalog
python -m mlops.governance.validate_catalog --dry-run
python -m mlops.governance.render_catalog --output mlops/governance/ui/index.html
```

Open the catalog locally:

`mlops/governance/ui/index.html`  
(Hint printed as `file:///.../mlops/governance/ui/index.html`)

HTML is **self-contained** (CSS/JS embedded) so `file://` works without fetch/CDN.

## Why this approach

Team machines are storage/RAM constrained. A JSON+HTML catalog meets the cahier des charges governance demonstration without another multi-GB platform.

## Limits

- Browser rendering not certified in offline agent sessions.  
- Cahier des charges PDF not found in the repo (only unrelated venv PDFs).  
- No legal compliance claim.  
- SQL grants not executed.
