# Access control matrix

Status: **TESTED** for PostgreSQL reader roles on Amal WSL (étape 3.21). Remaining rows stay **PROPOSED** unless a live check is recorded.

Principle: least privilege. Superset and Grafana read aggregates and operational metrics. They do not receive SELECT on `public.raw` or customer-level lakehouse files.

## Applied PostgreSQL identities (Amal, 13 December 2026)

| Role | Login | Superuser | CONNECT `smartcommerce_bi` | CONNECT `smartcommerce` | SELECT BI cube/views/predictions | SELECT `pipeline_metrics` / `monitoring.*` | INSERT/UPDATE/DELETE | SELECT `public.raw` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bi_superset_reader` | yes | no | yes | yes (default CONNECT) | yes | no | no | no |
| `bi_grafana_reader` | yes | no | yes | yes (default CONNECT) | no | yes | no | no |
| `bi_writer` | yes | no | yes | n/a | write path for publishers | n/a | publishers only | no grant claimed here |

Runtime datasource identities:

- Superset `SMARTCOMMERCE_BI_SQLALCHEMY_URI` uses `bi_superset_reader`.
- Grafana `POSTGRES_BI_USER` is `bi_grafana_reader`.

Salma JDBC rights were not modified in this session.

## Actor matrix

| Actor / Role | Kafka topic | Postgres `raw` | Delta lake | BI publish tables | Superset UI | Grafana UI | Airflow meta | MLflow meta | Secrets |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Salma (DE) | produce via Connect path | write via controlled jobs | read/write pipeline | no | optional read | optional read | no | no | local env only |
| Soumia (Analytics/ML) | no | no | read Gold | no | read dashboards | read | no | read experiments | local env only |
| Amal (MLOps) | collect status read-only | no (except ops) | read paths for orchestration | write via publishers | admin | admin | admin | admin | manages `.env` locally |
| `connect_jdbc_reader` / Salma JDBC user | n/a | SELECT intended | no | no | no | no | no | no | Connect env |
| `bi_writer` | no | no | no | INSERT/UPDATE | no | no | no | no | publisher env |
| `bi_superset_reader` | no | SELECT denied | no | SELECT aggregates/views | yes | no | no | no | Superset env |
| `bi_grafana_reader` | no | SELECT denied | no | SELECT metrics/health | no | yes | no | no | Grafana env |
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

## Residual limitations

- Reader roles can CONNECT to the source database because PostgreSQL default CONNECT is still available. They cannot SELECT `public.raw`.
- Write refusal was verified from catalog privileges (`has_table_privilege` INSERT/UPDATE/DELETE = false). Live INSERT probes were not executed, to avoid any accidental write to published tables.
- UI authentication: Airflow API returns 401 unauthenticated; Grafana dashboard API returns 401 unauthenticated; Superset serves a login page. Localhost binding is not a substitute for authentication.
- TLS, SSO and filesystem encryption are not demonstrated.
