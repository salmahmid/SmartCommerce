-- SmartCommerce proposed PostgreSQL roles & grants (Amal)
-- Status: SECURITY POLICY PROPOSED — POSTGRESQL PERMISSIONS VALIDATION PENDING
-- DO NOT EXECUTE in étape 3.11 offline sessions.
-- No passwords embedded. Create/alter passwords via controlled ops only.
-- Assumes databases/roles named in root .env.example / infrastructure init.

BEGIN;

-- ---------------------------------------------------------------------------
-- Application roles (idempotent-ish pattern; run after role existence checks)
-- Existing names from infrastructure are reused where possible.
-- ---------------------------------------------------------------------------

-- bi_writer: already intended for BI publishers (INSERT/UPDATE restitution)
-- bi_superset_reader / bi_grafana_reader: proposed read-only consumers
-- connect_jdbc_reader: proposed least-privilege read on source outbox only

DO $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bi_superset_reader') THEN
    CREATE ROLE bi_superset_reader LOGIN;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bi_grafana_reader') THEN
    CREATE ROLE bi_grafana_reader LOGIN;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'connect_jdbc_reader') THEN
    CREATE ROLE connect_jdbc_reader LOGIN;
  END IF;
END
$$;

-- ---------------------------------------------------------------------------
-- Source database (smartcommerce): Connect reader — SELECT on public.raw only
-- Do NOT grant raw to Superset/Grafana readers.
-- ---------------------------------------------------------------------------
-- \connect smartcommerce
-- GRANT CONNECT ON DATABASE smartcommerce TO connect_jdbc_reader;
-- GRANT USAGE ON SCHEMA public TO connect_jdbc_reader;
-- GRANT SELECT ON TABLE public.raw TO connect_jdbc_reader;

-- ---------------------------------------------------------------------------
-- BI database (smartcommerce_bi)
-- ---------------------------------------------------------------------------
-- \connect smartcommerce_bi
-- GRANT CONNECT ON DATABASE smartcommerce_bi TO bi_writer, bi_superset_reader, bi_grafana_reader;
-- GRANT USAGE ON SCHEMA bi TO bi_writer, bi_superset_reader, bi_grafana_reader;
-- GRANT USAGE ON SCHEMA public TO bi_writer, bi_grafana_reader;
-- GRANT USAGE ON SCHEMA monitoring TO bi_grafana_reader;

-- Writer (publishers): DML on restitution tables only
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA bi TO bi_writer;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE public.pipeline_metrics TO bi_writer;
-- GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA monitoring TO bi_writer;

-- Superset reader: aggregates/views only — never public.raw
-- GRANT SELECT ON
--   bi.sales_cube,
--   bi.sales_global,
--   bi.sales_monthly,
--   bi.sales_by_country,
--   bi.sales_by_category,
--   bi.sales_month_country,
--   bi.ml_predictions,
--   bi.next_day_forecast
-- TO bi_superset_reader;

-- Grafana reader: metrics + streaming health only
-- GRANT SELECT ON public.pipeline_metrics TO bi_grafana_reader;
-- GRANT SELECT ON ALL TABLES IN SCHEMA monitoring TO bi_grafana_reader;

-- Default privileges for future tables created by migrator role (adjust owner)
-- ALTER DEFAULT PRIVILEGES IN SCHEMA bi
--   GRANT SELECT ON TABLES TO bi_superset_reader;
-- ALTER DEFAULT PRIVILEGES IN SCHEMA monitoring
--   GRANT SELECT ON TABLES TO bi_grafana_reader;

-- Revoke overly broad PUBLIC grants if present (validate impact before apply)
-- REVOKE ALL ON SCHEMA bi FROM PUBLIC;
-- REVOKE ALL ON public.pipeline_metrics FROM PUBLIC;

COMMIT;

-- Explicit non-goals:
-- * No SUPERUSER for app roles
-- * No GRANT on public.raw to bi_superset_reader / bi_grafana_reader
-- * No cross-database access beyond intended metadata DBs
-- * Metadata DBs (airflow/mlflow/superset) keep dedicated owners from Compose init
