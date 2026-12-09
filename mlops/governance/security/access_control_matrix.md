# Access control matrix (PROPOSED)

Status: **SECURITY POLICY PROPOSED** — not applied to live PostgreSQL/Kafka.

Principle: least privilege. Superset/Grafana never read `public.raw` or customer-level lakehouse files.

| Actor / Role | Kafka topic | Postgres `raw` | Delta lake | BI publish tables | Superset UI | Grafana UI | Airflow meta | MLflow meta | Secrets |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Salma (DE) | produce via Connect path | write via controlled jobs | read/write pipeline | no | optional read | optional read | no | no | local env only |
| Soumia (Analytics/ML) | no | no | read Gold | no | read dashboards | read | no | read experiments | local env only |
| Amal (MLOps) | collect status read-only | no (except ops) | read paths for orchestration | write via publishers | admin (proposed) | admin (proposed) | admin | admin | manages `.env` locally |
| `connect_jdbc_reader` | n/a | **SELECT only** | no | no | no | no | no | no | Connect env |
| `bi_writer` | no | no | no | INSERT/UPDATE | no | no | no | no | publisher env |
| `bi_superset_reader` | no | **denied** | no | SELECT aggregates/views | yes | no | no | no | Superset env |
| `bi_grafana_reader` | no | **denied** | no | SELECT metrics/health | no | yes | no | no | Grafana env |
| Airflow metadata role | no | no | no | no | no | no | full meta DB | no | Airflow env |
| MLflow metadata role | no | no | no | no | no | no | no | full meta DB | MLflow env |
| Team viewer | no | no | no | no | read-only | read-only | no | read | none |

## Filesystem

| Path class | Salma | Soumia | Amal | BI tools |
| --- | --- | --- | --- | --- |
| `data/delta/**` | RW pipeline | R Gold/analytics inputs | R orchestration | denied |
| `data/checkpoints/**` | RW | no | R | denied |
| `reports/**` | RW quality/ops | R | RW | denied |
| `mlops/**` publishers | R | R | RW | n/a |
| `.env` | own machine | own machine | own machine | container secrets only |

Roles named above are **proposed**; infrastructure currently creates writer-oriented DB users — live grants = **POSTGRESQL PERMISSIONS VALIDATION PENDING**.
