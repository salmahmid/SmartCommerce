# Datasource provisioning — do not duplicate

**Single source of truth** for the PostgreSQL datasource:

`mlops/infrastructure/grafana/provisioning/datasources/bi-postgres.yml`

- UID: `smartcommerce-bi`
- Name: `SmartCommerce BI`
- Secrets: environment variables only (`$POSTGRES_BI_PASSWORD`, …)

This monitoring package **intentionally does not** ship a second datasource YAML, to avoid concurrent conflicting provisioning.

Dashboard JSON files reference `{"type":"postgres","uid":"smartcommerce-bi"}`.

## Proposed read-only Grafana DB role (not applied)

```sql
-- PROPOSED — collective validation + RUNTIME VALIDATION PENDING
CREATE ROLE bi_grafana_reader LOGIN PASSWORD '...';
GRANT CONNECT ON DATABASE smartcommerce_bi TO bi_grafana_reader;
GRANT USAGE ON SCHEMA public, bi, monitoring TO bi_grafana_reader;
GRANT SELECT ON public.pipeline_metrics TO bi_grafana_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO bi_grafana_reader;
-- Explicitly no access to public.raw / customer identifiers / lakehouse.
```
