-- SmartCommerce proposed PostgreSQL roles & grants (Amal)
-- Status: COLLECTIVE VALIDATED 2026-12-09 (étape 3.19) — apply via apply_proposed_roles.sh
-- No passwords embedded. Passwords set by apply script from env (ALTER ROLE).
-- Assumes databases/roles named in root .env.example / infrastructure init.
-- Does NOT grant public.raw to BI readers. Does NOT touch Salma JDBC identity.

BEGIN;

-- ---------------------------------------------------------------------------
-- Application roles (idempotent)
-- ---------------------------------------------------------------------------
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

COMMIT;

-- Explicit non-goals (enforced by apply script grants, not this CREATE block):
-- * No SUPERUSER for app roles
-- * No GRANT on public.raw to bi_superset_reader / bi_grafana_reader
-- * No cross-database access beyond intended metadata DBs
-- * Metadata DBs (airflow/mlflow/superset) keep dedicated owners from Compose init
