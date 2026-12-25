-- SupplyPulse — Phase 7 Read-Only Dashboard Role
-- Least-privilege PostgreSQL role for Streamlit: SELECT only on gold, silver, and ops.
-- Connection also sets default_transaction_read_only=on for defense in depth.

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'supplypulse_reader') THEN
        CREATE ROLE supplypulse_reader LOGIN PASSWORD 'supplypulse_readonly_local';
    END IF;
END
$$;

ALTER ROLE supplypulse_reader SET default_transaction_read_only = on;

GRANT CONNECT ON DATABASE supplypulse TO supplypulse_reader;
GRANT USAGE ON SCHEMA gold, silver, ops TO supplypulse_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO supplypulse_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA silver TO supplypulse_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA ops TO supplypulse_reader;

-- Ensure future dbt/pipeline tables in these schemas remain readable automatically
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO supplypulse_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA silver GRANT SELECT ON TABLES TO supplypulse_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA ops GRANT SELECT ON TABLES TO supplypulse_reader;

-- Explicitly ensure no write access to core Medallion schemas
REVOKE CREATE ON SCHEMA gold, silver, bronze, ops, airflow_meta FROM supplypulse_reader;
