# RGPD / privacy assessment (academic, non-legal certification)

Status: **RGPD APPLICABILITY REVIEW PENDING**

This document is a **technical governance analysis** for the EMSI SmartCommerce project. It is **not** a legal opinion and **does not** certify GDPR/RGPD compliance.

## Scope uncertainty

- Dataset: Online Retail II (UCI), UK historical retail transactions.
- Project: academic Big Data pipeline in Morocco (EMSI).
- **Applicability of EU GDPR / Moroccan Loi 09-08** to this student platform is **not determined** here.
- Official legal texts were **not fetched** in this session; no invented citations.

## Measures actually applied

- `.env` excluded from Git and stored locally with mode `600`.
- Catalog stores no Customer ID sample values.
- BI and Grafana dashboards consume aggregates, predictions and operational metrics.
- Reader roles `bi_superset_reader` and `bi_grafana_reader` have SELECT-only grants and no SELECT on `public.raw`.
- Service ports observed on localhost only.
- Historical lake tables were preserved; isolated Kafka demo events were not written into historical Bronze/Silver/Gold.

## Measures proposed, not implemented as legal controls

- Formal purpose register signed by the team.
- Automated retention jobs and Delta vacuum erasure procedure.
- Filesystem ACLs on `data/delta`.
- TLS, disk encryption evidence, SSO.
- Data subject request workflow.

## Residual risks

- Customer identifiers remain in source, Bronze, Silver, Gold, Kafka payloads and isolated demo events.
- Public UCI availability does not prove anonymity of copies on this platform.
- Reader CONNECT to the source database is still possible even though SELECT on `public.raw` is denied.
- Logs and Windows screenshots may contain operational identifiers if a teammate captures raw tables; demo screenshots should stay on aggregate dashboards.
- Isolated Kafka DAG dry-run computed cube/ML artefacts under `data/tmp/`; those files stay local and gitignored.

## Proposed retention policy

See `privacy/retention_policy.md`. Durations are academic proposals. No deletion was executed on 13 December 2026.

## Potentially identifying data

| Field | Treatment |
| --- | --- |
| `Customer ID` / `customer_id` | Potentially pseudonymous / indirectly identifying until proven otherwise. **Not declared anonymized.** |
| `Invoice` / `invoice` | Transaction identifier; CONFIDENTIAL in the catalog. |
| `source_row_id` | Technical reconciliation key, not customer anonymization. |
| Country | Not treated as a direct identifier in this catalog; still internal. |
| BI aggregates | INTERNAL; still filter one `run_id` during demonstration. |

## Principles reviewed (technical lens)

| Principle | Observation | Gap |
| --- | --- | --- |
| Purpose limitation | Academic analytics/ML demo | No formal purpose register signed |
| Data minimization | BI/Grafana use aggregates; lake keeps row-level | Row-level retained for pipeline fidelity |
| Retention | Proposed academic windows | No automated erasure |
| Accuracy | Quality flags / GX | Business rules still PROPOSED |
| Confidentiality | Localhost binds, reader grants applied | TLS unproven; source CONNECT residual |
| Pseudonymisation | Customer ID kept as text | Anonymity **not demonstrated** |
| Rights of individuals | Not operable on UCI research dump | Inventory marks undetermined |
| Accountability | Catalog + lineage + ownership | Legal controller/processor roles undetermined |

## Verdict

- Governance artefacts: **IMPLEMENTED / TESTED** for academic demonstration.
- Legal compliance: **not declared**.
- Next: supervisory/legal review if the project leaves the classroom sandbox (**RGPD APPLICABILITY REVIEW PENDING**).
