# Processing inventory (academic)

| Field | Content |
| --- | --- |
| Source | Online Retail II (UCI) + optional Kafka replay of outbox rows / isolated demo events |
| Academic purpose | Build/demonstrate a Big Data + MLOps retail pipeline |
| Data categories | Transaction lines; product fields; country; **customer identifier**; technical lineage ids |
| Operations | Ingest, reconcile, quarantine, aggregate, forecast, publish BI/metrics, monitor Connect |
| Destinations | Local Delta lake, PostgreSQL, Kafka, MLflow, Superset, Grafana on Amal WSL |
| Technical owners | Salma (lake), Soumia (analytics/ML), Amal (MLOps/governance) |
| Authorized access | Per `security/access_control_matrix.md` |
| Retention | Per `retention_policy.md` (proposed) |
| Risks | Customer identifier exposure; secret leakage; residual source CONNECT |
| Protections | Local binds, gitignore secrets, aggregate dashboards, applied reader roles, no Customer ID samples in catalog |

## Applied vs proposed

- Applied: localhost binds, `.env` mode 600, reader SELECT-only grants, catalog classification CONFIDENTIAL for customer identifiers.
- Proposed: automated retention, erasure procedure, TLS, legal purpose register.

## Undetermined legal fields

- Legal basis
- Data controller / processor designation
- Cross-border transfer mechanism
- Data subject consent (not applicable as collected by students from UCI file)
- DPO contact

Do **not** invent these values. Customer identifiers are not treated as anonymized.
