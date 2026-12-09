# Processing inventory (academic)

| Field | Content |
| --- | --- |
| Source | Online Retail II (UCI) + optional Kafka replay of outbox rows |
| Academic purpose | Build/demonstrate a Big Data + MLOps retail pipeline |
| Data categories | Transaction lines; product fields; country; **customer identifier**; technical lineage ids |
| Operations | Ingest, reconcile, quarantine, aggregate, forecast, publish BI/metrics, monitor Connect |
| Destinations | Local Delta lake, optional Postgres/Kafka/MLflow/Superset/Grafana on teammate machines |
| Technical owners | Salma (lake), Soumia (analytics/ML), Amal (MLOps/governance) |
| Authorized access | Per `security/access_control_matrix.md` (proposed) |
| Retention | Per `retention_policy.md` (proposed) |
| Risks | See threat model; customer identifier exposure; secret leakage |
| Protections | Local binds, gitignore secrets, aggregate dashboards, proposed reader roles |

## Undetermined legal fields

- Legal basis  
- Data controller / processor designation  
- Cross-border transfer mechanism  
- Data subject consent (not applicable as collected by students from UCI file)  
- DPO contact  

Do **not** invent these values.
