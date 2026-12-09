# RGPD / privacy assessment (academic, non-legal certification)

Status: **RGPD APPLICABILITY REVIEW PENDING**

This document is a **technical governance analysis** for the EMSI SmartCommerce project. It is **not** a legal opinion and **does not** certify GDPR/RGPD compliance.

## Scope uncertainty

- Dataset: Online Retail II (UCI), UK historical retail transactions.  
- Project: academic Big Data pipeline in Morocco (EMSI).  
- **Applicability of EU GDPR / Moroccan Loi 09-08** to this student platform is **not determined** here.  
- Official legal texts were **not fetched** in this offline session; no invented citations.

## Principles reviewed (technical lens)

| Principle | Observation | Gap |
| --- | --- | --- |
| Purpose limitation | Academic analytics/ML demo | No formal purpose register signed |
| Data minimization | BI/Grafana use aggregates; lake keeps row-level | Row-level retained for pipeline fidelity |
| Retention | Proposed academic windows | No automated erasure |
| Accuracy | Quality flags / GX | Business rules still PROPOSED |
| Confidentiality | Localhost binds, role proposals | Grants not applied; TLS unproven |
| Pseudonymisation | Customer ID kept as text | Anonymity **not demonstrated** |
| Rights of individuals | Not operable on UCI research dump | Inventory marks undetermined |
| Accountability | Catalog + lineage + ownership | Legal controller/processor roles undetermined |

## Customer ID stance

Treat `Customer ID` / `customer_id` as **potentially pseudonymous / indirectly identifying** until an authoritative anonymisation analysis is provided. Public availability of UCI files ≠ proof of anonymity inside this platform’s copies.

## Verdict

- Governance artefacts: **IMPLEMENTED** for academic demonstration.  
- Legal compliance: **not declared**.  
- Next: supervisory/legal review if the project leaves the classroom sandbox (**RGPD APPLICABILITY REVIEW PENDING**).
